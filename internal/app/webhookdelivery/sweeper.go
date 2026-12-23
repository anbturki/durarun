package webhookdelivery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/internal/secretbox"
)

// HTTPDoer executes one delivery POST. Satisfied by *http.Client; the concrete
// client (timeout, egress-guarded transport, no-redirect policy) is built in the
// composition root so this package owns no transport construction.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Signer answers the webhook-signature value of one delivery.
type Signer interface {
	Sign(msgID string, timestamp int64, body []byte) string
}

// SignerFactory builds the Signer for an endpoint's secrets, the current one first. The
// Standard Webhooks implementation is injected from the composition root.
type SignerFactory interface {
	NewSigner(secrets ...string) (Signer, error)
}

const (
	defaultInterval = time.Second
	// snippetCap bounds the stored slice of a response body: enough to debug a
	// rejection, not enough for a hostile receiver to bloat the attempt log.
	snippetCap = 512

	headerContentType = "Content-Type"
	headerUserAgent   = "User-Agent"
	headerWebhookID   = "webhook-id"
	headerTimestamp   = "webhook-timestamp"
	headerSignature   = "webhook-signature"
	contentTypeJSON   = "application/json"
	// webhookUserAgent identifies engine-sent deliveries; the version is the signed
	// header-set format, bumped when the header contract below changes.
	webhookUserAgent = "Duraton-Webhooks/1"
	// redactedHeaderValue replaces a sensitive response-header value so the attempt record
	// still shows the header was present without persisting the secret.
	redactedHeaderValue = "[redacted]"
)

// sensitiveResponseHeaderNames are response headers whose value may carry a
// credential a receiver returned (a set cookie, an auth challenge). The delivery
// target is a user-configured URL, so its response is untrusted: these values are
// redacted before persisting rather than stored in cleartext and served to any
// namespace reader.
var sensitiveResponseHeaderNames = map[string]struct{}{
	"set-cookie":          {},
	"cookie":              {},
	"authorization":       {},
	"proxy-authorization": {},
	"www-authenticate":    {},
	"proxy-authenticate":  {},
}

// sensitiveHeaderMarkers redact any response header whose name embeds one of these
// (e.g. X-Api-Key, X-Amz-Security-Token), covering vendor-specific credential
// headers the exact-name set can't enumerate.
var sensitiveHeaderMarkers = []string{"api-key", "apikey", "token", "secret", "password"}

func isSensitiveResponseHeader(name string) bool {
	n := strings.ToLower(name)
	if _, ok := sensitiveResponseHeaderNames[n]; ok {
		return true
	}
	for _, marker := range sensitiveHeaderMarkers {
		if strings.Contains(n, marker) {
			return true
		}
	}
	return false
}

// Deps are the sweeper's collaborators. Cipher may be nil (no webhook secret key):
// custom sends still deliver unsigned, but an endpoint delivery then fails to sign.
// DeliveryStore is the persistence the sweeper drains due deliveries through: it claims a
// batch under a lease, records each attempt and its effect on the endpoint, and settles
// the outcome. The sql store satisfies it.
type DeliveryStore interface {
	ClaimDueWebhookDeliveries(ctx context.Context, in domain.ClaimWebhookDeliveriesInput) ([]domain.WebhookDelivery, error)
	ThrottleWebhookEndpoint(ctx context.Context, id string, policy domain.WebhookThrottlePolicy, answer domain.WebhookThrottleAnswer) (domain.WebhookThrottle, error)
	GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	RecordWebhookAttempt(ctx context.Context, a domain.WebhookDeliveryAttempt) error
	SettleWebhookDelivery(ctx context.Context, id, owner string, status domain.DeliveryStatus, attempts int, nextAttemptAt *time.Time) error
	RecordWebhookEndpointOutcome(ctx context.Context, id string, succeeded bool, at time.Time) (*time.Time, error)
	DisableWebhookEndpoint(ctx context.Context, id string, reason domain.WebhookDisabledReason, at time.Time) error
}

// EventSink sends a webhooks/ event the sweeper raises, best effort.
type EventSink interface {
	Send(ctx context.Context, ev domain.WebhookEvent)
}

// Health turns off an endpoint whose every attempt has failed for DisableAfter, when
// AutoDisable is on.
type Health struct {
	AutoDisable  bool
	DisableAfter time.Duration
}

type Deps struct {
	Store   DeliveryStore
	Events  EventSink
	Clock   domain.Clock
	IDGen   domain.IDGen
	Cipher  *secretbox.Cipher
	Client  HTTPDoer
	Signers SignerFactory
	Retry   RetryPolicy
	Health  Health
	// Throttle slows an endpoint that answered 429, 502 or 504.
	Throttle domain.WebhookThrottlePolicy
	Log      *slog.Logger
	Owner    string
	// Workers bounds the deliveries in flight at once, and 0 claims none (delivery paused);
	// EndpointConcurrency bounds them per endpoint, so one slow receiver holds at most that
	// many workers.
	Workers             int
	EndpointConcurrency int
	Interval            time.Duration
	LeaseMs             int64
}

// Sweeper drains due webhook deliveries: claim a batch once, sign, POST, record the
// attempt, and settle each delivery's status, on a bounded pool of workers. It keeps the
// cron sweeper's lease-once + detached-context shape so it is correct single-binary and
// clustered.
type Sweeper struct {
	deps     Deps
	inFlight atomic.Int64
	wg       sync.WaitGroup
}

func New(d Deps) *Sweeper {
	if d.Interval <= 0 {
		d.Interval = defaultInterval
	}
	d.EndpointConcurrency = max(d.EndpointConcurrency, 1)
	return &Sweeper{deps: d}
}

// Run sweeps until ctx ends, then waits for the deliveries in flight to settle.
func (s *Sweeper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.deps.Interval)
	defer ticker.Stop()
	defer s.wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Sweep(ctx)
		}
	}
}

// Wait returns once the deliveries Sweep started have settled.
func (s *Sweeper) Wait() { s.wg.Wait() }

// sweep claims as many due deliveries as there are idle workers and starts one worker per
// delivery.
func (s *Sweeper) Sweep(ctx context.Context) {
	idle := s.deps.Workers - int(s.inFlight.Load())
	if idle < 1 {
		return
	}
	claimed, err := s.deps.Store.ClaimDueWebhookDeliveries(ctx, domain.ClaimWebhookDeliveriesInput{
		Owner: s.deps.Owner, Lease: time.Duration(s.deps.LeaseMs) * time.Millisecond, Now: s.deps.Clock.Now(),
		Limit: idle, EndpointConcurrency: s.deps.EndpointConcurrency,
	})
	if err != nil {
		s.deps.Log.Error("webhook claim", "err", err)
		return
	}
	for _, d := range claimed {
		s.inFlight.Add(1)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.inFlight.Add(-1)
			s.deliver(ctx, d)
		}()
	}
}

// deliver makes one attempt on a claimed delivery. It works on a detached context (like
// cron) so a shutdown mid-attempt still settles the row the sweep claimed, rather than
// leaving it leased until the lease expires.
func (s *Sweeper) deliver(ctx context.Context, d domain.WebhookDelivery) {
	workCtx := context.WithoutCancel(ctx)
	attempt := d.Attempts + 1
	res := s.attempt(workCtx, d, attempt)
	status, next := s.settlement(res, attempt, d.MaxAttempts)
	settled := s.deps.Store.SettleWebhookDelivery(workCtx, d.ID, s.deps.Owner, status, attempt, next)
	switch {
	case errors.Is(settled, domain.ErrWebhookDeliveryLeaseLost):
		s.deps.Log.Warn("webhook settle: lease lost, the newer claim settles it", "delivery", d.ID)
	case settled != nil:
		s.deps.Log.Error("webhook settle", "delivery", d.ID, "err", settled)
	}
	if settled == nil && status == domain.DeliveryExhausted {
		s.exhausted(workCtx, d, attempt)
	}
	s.recordHealth(workCtx, d, res)
	s.pace(workCtx, d, res)
}

// pace moves the endpoint's throttle after an answer: a 429, 502 or 504 slows it, and any
// answer to an endpoint already throttled keeps its pace or, on a success, speeds it up. An
// unthrottled endpoint answering anything else is left alone, with no write.
func (s *Sweeper) pace(ctx context.Context, d domain.WebhookDelivery, res attemptResult) {
	moves := res.throttled || res.endpointThrottled
	if d.EndpointID == "" || !res.reached || res.verdict == verdictGone || !moves {
		return
	}
	next, err := s.deps.Store.ThrottleWebhookEndpoint(ctx, d.EndpointID, s.deps.Throttle, domain.WebhookThrottleAnswer{
		SentAt: res.sentAt, At: s.deps.Clock.Now(), Throttled: res.throttled,
		Succeeded: res.verdict == verdictSucceeded, RetryAfter: res.retryAfter,
	})
	if err != nil {
		s.deps.Log.Error("webhook endpoint throttle", "endpoint", d.EndpointID, "err", err)
		return
	}
	if res.throttled && !res.endpointThrottled {
		s.deps.Log.Info("webhook endpoint throttled", "endpoint", d.EndpointID, "delay", next.Delay)
	}
}

// exhausted sends webhooks/delivery.exhausted for an endpoint delivery whose schedule ran
// out, to every endpoint but its own; a webhooks/ event or a ctx.webhook.send, to an
// endpoint or a URL, raises none (the loop guard: a workflow triggered on the notice could
// send again).
func (s *Sweeper) exhausted(ctx context.Context, d domain.WebhookDelivery, attempts int) {
	if d.EndpointID == "" || d.EventType.EngineSent() || d.EventType == domain.WebhookCustomSend {
		return
	}
	data, err := json.Marshal(domain.WebhookDeliveryExhaustedData{
		EndpointID: d.EndpointID, DeliveryID: d.ID, EventID: eventID(d), EventType: d.EventType, Attempts: attempts,
	})
	if err != nil {
		s.deps.Log.Error("webhook exhausted event", "delivery", d.ID, "err", err)
		return
	}
	s.send(ctx, domain.WebhookEvent{
		ID: exhaustedEventID(d.ID, attempts), NamespaceID: d.NamespaceID, App: d.App, Type: domain.WebhookDeliveryExhaustedEvent,
		Data: data, SubjectID: d.ID, At: s.deps.Clock.Now(), Except: d.EndpointID,
	})
}

func (s *Sweeper) send(ctx context.Context, ev domain.WebhookEvent) {
	if s.deps.Events != nil {
		s.deps.Events.Send(ctx, ev)
	}
}

// exhaustedEventID is stable for one delivery's exhaustion, so settling it again sends no
// second notice.
func exhaustedEventID(deliveryID string, attempts int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "exhausted\x00%s\x00%d", deliveryID, attempts))
	return hex.EncodeToString(sum[:16])
}

// verdict is how one POST resolved.
type verdict int

const (
	verdictDead verdict = iota
	verdictSucceeded
	verdictRetry
	verdictGone
)

// attemptResult is the verdict of one attempt, the Retry-After it was answered with,
// whether it reached the endpoint at all (an unsignable or disabled delivery did not), when
// it was sent, whether the answer is one to throttle on, and whether the endpoint was
// already throttled.
type attemptResult struct {
	verdict           verdict
	retryAfter        time.Duration
	reached           bool
	sentAt            time.Time
	throttled         bool
	endpointThrottled bool
}

func (s *Sweeper) attempt(ctx context.Context, d domain.WebhookDelivery, attempt int) attemptResult {
	body := d.Payload
	if len(body) == 0 {
		body = []byte("{}")
	}
	// Wall-clock send time: the signature timestamp is checked against a receiver's real
	// clock (its tolerance window), and the webhook-timestamp header carries this same t.
	t := time.Now().Unix()
	msgID := eventID(d)
	to, err := s.target(ctx, d, msgID, t, body)
	if err != nil {
		s.record(ctx, d, attempt, attemptRecord{outcome: domain.AttemptSkipped, errMsg: err.Error()})
		return attemptResult{}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, to.url, bytes.NewReader(body))
	if err != nil {
		s.record(ctx, d, attempt, attemptRecord{outcome: domain.AttemptConnectionError, errMsg: err.Error()})
		return attemptResult{}
	}
	reqHeaders := requestHeaders(msgID, t, to.signature)
	for k, v := range reqHeaders {
		req.Header.Set(k, v)
	}

	start := s.deps.Clock.Now()
	resp, err := s.deps.Client.Do(req)
	durationMs := int(s.deps.Clock.Now().Sub(start) / time.Millisecond)
	if err != nil {
		outcome, retryable := classifyTransportErr(err)
		s.record(ctx, d, attempt, attemptRecord{
			outcome: outcome, errMsg: err.Error(), durationMs: durationMs, reqHeaders: reqHeaders, requestBytes: len(body),
		})
		if retryable {
			return attemptResult{verdict: verdictRetry, reached: true, sentAt: start, endpointThrottled: to.throttled}
		}
		return attemptResult{}
	}
	defer func() { _ = resp.Body.Close() }()

	snippet := readSnippet(resp.Body)
	outcome, v := classifyStatus(resp.StatusCode)
	s.record(ctx, d, attempt, attemptRecord{
		outcome:         outcome,
		statusCode:      resp.StatusCode,
		responseSnippet: snippet,
		durationMs:      durationMs,
		reqHeaders:      reqHeaders,
		respHeaders:     flattenHeader(resp.Header),
		requestBytes:    len(body),
	})
	return attemptResult{
		verdict: v, retryAfter: retryAfter(resp, s.deps.Clock.Now()), reached: true, sentAt: start,
		throttled: domain.WebhookThrottleStatus(resp.StatusCode), endpointThrottled: to.throttled,
	}
}

func eventID(d domain.WebhookDelivery) string {
	if d.EventID != "" {
		return d.EventID
	}
	return d.ID
}

// requestHeaders is the header set sent on a delivery POST, the Standard Webhooks headers
// ("Webhook headers") with the signature absent on a custom send that has no endpoint
// secret. Recorded verbatim so the attempt record shows the true wire.
func requestHeaders(msgID string, t int64, signature string) map[string]string {
	h := map[string]string{
		headerContentType: contentTypeJSON,
		headerUserAgent:   webhookUserAgent,
		headerWebhookID:   msgID,
		headerTimestamp:   strconv.FormatInt(t, 10),
	}
	if signature != "" {
		h[headerSignature] = signature
	}
	return h
}

// flattenHeader collapses an http.Header into a plain map, joining a header's
// repeated values with ", " (RFC 9110 section 5.3) so the response set round-trips as
// JSON. A sensitive header's value is redacted at capture so a receiver-returned
// credential never reaches durable storage.
func flattenHeader(h http.Header) map[string]string {
	if len(h) == 0 {
		return nil
	}
	m := make(map[string]string, len(h))
	for k, v := range h {
		if isSensitiveResponseHeader(k) {
			m[k] = redactedHeaderValue
			continue
		}
		m[k] = strings.Join(v, ", ")
	}
	return m
}

var errEndpointDisabled = errors.New("endpoint is disabled")

// target is where one attempt goes: its URL, its webhook-signature value ("" for a send to
// a URL, which has no shared secret) and whether the endpoint is throttled.
type target struct {
	url       string
	signature string
	throttled bool
}

// target resolves an endpoint delivery against the endpoint as it is now: its current URL,
// so a retry follows an owner's edit, signed with its current secret and, while a
// rotation's overlap lasts, the one it replaced. A send to a URL keeps the URL it was
// enqueued with. A disabled endpoint or a secret that cannot be opened is an error, so the
// attempt records as skipped.
func (s *Sweeper) target(ctx context.Context, d domain.WebhookDelivery, msgID string, t int64, body []byte) (target, error) {
	if d.EndpointID == "" {
		return target{url: d.URL}, nil
	}
	ep, err := s.deps.Store.GetWebhookEndpoint(ctx, d.EndpointID)
	if err != nil {
		return target{}, fmt.Errorf("resolve endpoint: %w", err)
	}
	if !ep.Enabled {
		return target{}, errEndpointDisabled
	}
	if s.deps.Cipher == nil {
		return target{}, errors.New("webhook secret key not configured")
	}
	sealed := ep.SigningSecrets(s.deps.Clock.Now())
	secrets := make([]string, 0, len(sealed))
	for _, enc := range sealed {
		secret, err := s.deps.Cipher.Open(enc)
		if err != nil {
			return target{}, fmt.Errorf("open endpoint secret: %w", err)
		}
		secrets = append(secrets, string(secret))
	}
	signer, err := s.deps.Signers.NewSigner(secrets...)
	if err != nil {
		return target{}, fmt.Errorf("endpoint secret: %w", err)
	}
	return target{url: ep.URL, signature: signer.Sign(msgID, t, body), throttled: ep.Throttle.Active()}, nil
}

// settlement maps an attempt outcome onto the delivery's next status and retry time: a
// success or permanent failure is terminal (succeeded/dead); a retryable failure with
// attempts left waits its slot of the schedule, else exhausts.
func (s *Sweeper) settlement(res attemptResult, attempt, maxAttempts int) (domain.DeliveryStatus, *time.Time) {
	switch {
	case res.verdict == verdictSucceeded:
		return domain.DeliverySucceeded, nil
	case res.verdict == verdictRetry && attempt < maxAttempts:
		next := s.deps.Clock.Now().Add(s.deps.Retry.Delay(attempt, res.retryAfter))
		return domain.DeliveryFailed, &next
	case res.verdict == verdictRetry:
		return domain.DeliveryExhausted, nil
	default:
		return domain.DeliveryDead, nil
	}
}

// recordHealth keeps the endpoint's failing streak: a success ends it, a failure starts it,
// a 410 turns the endpoint off, and so does a streak past the auto-disable window
// (Standard Webhooks, "Delivery success and failure"; Svix's disable rule,
// https://docs.svix.com/retries).
func (s *Sweeper) recordHealth(ctx context.Context, d domain.WebhookDelivery, res attemptResult) {
	if d.EndpointID == "" || !res.reached {
		return
	}
	now := s.deps.Clock.Now()
	if res.verdict == verdictGone {
		s.disable(ctx, d, domain.WebhookDisabledGone, now)
		return
	}
	since, err := s.deps.Store.RecordWebhookEndpointOutcome(ctx, d.EndpointID, res.verdict == verdictSucceeded, now)
	if err != nil {
		s.deps.Log.Error("webhook endpoint outcome", "endpoint", d.EndpointID, "err", err)
		return
	}
	failingTooLong := since != nil && now.Sub(*since) >= s.deps.Health.DisableAfter
	if s.deps.Health.AutoDisable && failingTooLong {
		s.disable(ctx, d, domain.WebhookDisabledFailing, now)
	}
}

func (s *Sweeper) disable(ctx context.Context, d domain.WebhookDelivery, reason domain.WebhookDisabledReason, at time.Time) {
	if err := s.deps.Store.DisableWebhookEndpoint(ctx, d.EndpointID, reason, at); err != nil {
		s.deps.Log.Error("webhook endpoint disable", "endpoint", d.EndpointID, "err", err)
		return
	}
	s.deps.Log.Info("webhook endpoint disabled", "endpoint", d.EndpointID, "reason", string(reason))
	data, err := json.Marshal(domain.WebhookEndpointEventData{EndpointID: d.EndpointID, Reason: reason})
	if err != nil {
		s.deps.Log.Error("webhook disabled event", "endpoint", d.EndpointID, "err", err)
		return
	}
	s.send(ctx, domain.WebhookEvent{
		ID: s.deps.IDGen.NewID(), NamespaceID: d.NamespaceID, App: d.App, Type: domain.WebhookEndpointDisabledEvent,
		Data: data, SubjectID: d.EndpointID, At: at, Except: d.EndpointID,
	})
}

// attemptRecord is the variable outcome of one POST, assembled by attempt() and
// passed to record() (a struct rather than a long positional argument list).
type attemptRecord struct {
	outcome         domain.AttemptOutcome
	statusCode      int
	responseSnippet string
	errMsg          string
	durationMs      int
	reqHeaders      map[string]string
	respHeaders     map[string]string
	requestBytes    int
}

func (s *Sweeper) record(ctx context.Context, d domain.WebhookDelivery, attempt int, r attemptRecord) {
	a := domain.WebhookDeliveryAttempt{
		ID:              s.deps.IDGen.NewID(),
		DeliveryID:      d.ID,
		NamespaceID:     d.NamespaceID,
		Attempt:         attempt,
		Outcome:         r.outcome,
		StatusCode:      r.statusCode,
		ResponseSnippet: r.responseSnippet,
		Error:           r.errMsg,
		DurationMs:      r.durationMs,
		RequestHeaders:  r.reqHeaders,
		ResponseHeaders: r.respHeaders,
		CreatedAt:       s.deps.Clock.Now(),
		RequestBytes:    r.requestBytes,
	}
	if err := s.deps.Store.RecordWebhookAttempt(ctx, a); err != nil {
		s.deps.Log.Error("record webhook attempt", "delivery", d.ID, "err", err)
	}
}

func readSnippet(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, snippetCap))
	return string(b)
}

// classifyStatus follows Standard Webhooks ("Delivery success and failure"): 2xx succeeds;
// 410 Gone stops sending to the endpoint; 408, 429 and 5xx are retried; a 3xx or any
// other 4xx is permanent.
func classifyStatus(code int) (domain.AttemptOutcome, verdict) {
	switch {
	case code >= 200 && code < 300:
		return domain.AttemptSucceeded, verdictSucceeded
	case code == http.StatusGone:
		return domain.AttemptHTTPError, verdictGone
	case code == http.StatusRequestTimeout || code == http.StatusTooManyRequests || code >= 500:
		return domain.AttemptHTTPError, verdictRetry
	default:
		return domain.AttemptHTTPError, verdictDead
	}
}

// classifyTransportErr decides whether a failed POST is worth retrying. An
// egress-blocked destination is permanent (dead); a timeout or transient transport
// error is retryable.
func classifyTransportErr(err error) (domain.AttemptOutcome, bool) {
	if errors.Is(err, egress.ErrBlocked) {
		return domain.AttemptConnectionError, false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return domain.AttemptTimeout, true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return domain.AttemptTimeout, true
	}
	return domain.AttemptConnectionError, true
}
