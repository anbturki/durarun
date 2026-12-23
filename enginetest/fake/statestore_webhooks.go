package fake

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	defaultWebhookDeliveryLimit = 100
	maxWebhookDeliveryLimit     = 1000
)

func copySource(r domain.WebhookSource) domain.WebhookSource {
	r.SecretEnc = bytes.Clone(r.SecretEnc)
	if r.SecretEnc == nil {
		r.SecretEnc = []byte{}
	}
	return r
}

// CreateWebhookSource mirrors the three unique indexes: a clash on the id or on the
// per-namespace name reads as a name conflict and a clash on the token as a token
// conflict, which is how sqlstore maps the violated index.
func (s *StateStore) CreateWebhookSource(_ context.Context, r domain.WebhookSource) error {
	if err := requireNamespace(r.NamespaceID); err != nil {
		return err
	}
	if r.SecretEnc == nil {
		return wrap("create webhook source", errNullColumn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.sources[r.ID]; taken {
		return domain.ErrWebhookSourceNameTaken
	}
	for _, other := range s.sources {
		if other.Token == r.Token {
			return domain.ErrWebhookTokenTaken
		}
		sameName := r.Name != "" && other.Name == r.Name && other.NamespaceID == r.NamespaceID
		if sameName {
			return domain.ErrWebhookSourceNameTaken
		}
	}
	r.CreatedAt, r.UpdatedAt = pgTime(r.CreatedAt), pgTime(r.UpdatedAt)
	r.DedupePeriod = time.Duration(r.DedupePeriod.Milliseconds()) * time.Millisecond
	s.sources[r.ID] = copySource(r)
	return nil
}

func (s *StateStore) ListWebhookSources(_ context.Context, namespaceID string) ([]domain.WebhookSource, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.WebhookSource
	for _, r := range s.sources {
		if r.NamespaceID == namespaceID {
			out = append(out, copySource(r))
		}
	}
	slices.SortFunc(out, func(a, b domain.WebhookSource) int { return newestFirst(a.CreatedAt, b.CreatedAt, a.ID, b.ID) })
	return out, nil
}

func newestFirst(aAt, bAt time.Time, aID, bID string) int {
	if c := bAt.Compare(aAt); c != 0 {
		return c
	}
	return strings.Compare(bID, aID)
}

func (s *StateStore) GetWebhookSourceByToken(_ context.Context, token string) (domain.WebhookSource, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.sources {
		if r.Token == token && r.Enabled {
			return copySource(r), nil
		}
	}
	return domain.WebhookSource{}, domain.ErrWebhookSourceNotFound
}

// endpointRow keeps the subscription set JSON-encoded, as the event_kinds column does.
type endpointRow struct {
	endpoint domain.WebhookEndpoint
	kinds    json.RawMessage
}

func (e *endpointRow) read() (domain.WebhookEndpoint, error) {
	out := e.endpoint
	out.SecretEnc = bytes.Clone(e.endpoint.SecretEnc)
	if out.SecretEnc == nil {
		out.SecretEnc = []byte{}
	}
	out.PreviousSecretEnc = bytes.Clone(e.endpoint.PreviousSecretEnc)
	out.PreviousSecretExpiresAt, out.FailingSince = cloneTime(e.endpoint.PreviousSecretExpiresAt), cloneTime(e.endpoint.FailingSince)
	out.Throttle = cloneThrottle(e.endpoint.Throttle)
	out.EventTypes = nil
	if err := json.Unmarshal(e.kinds, &out.EventTypes); err != nil {
		return domain.WebhookEndpoint{}, wrap("scan event_kinds", err)
	}
	return out, nil
}

func eventTypesJSON(types []domain.WebhookEventType) (json.RawMessage, error) {
	if len(types) == 0 {
		return json.RawMessage("[]"), nil
	}
	return json.Marshal(types)
}

func (s *StateStore) CreateWebhookEndpoint(_ context.Context, e domain.WebhookEndpoint) error {
	if err := requireNamespace(e.NamespaceID); err != nil {
		return err
	}
	if e.SecretEnc == nil {
		return wrap("create webhook endpoint", errNullColumn)
	}
	kinds, err := eventTypesJSON(e.EventTypes)
	if err != nil {
		return wrap("create webhook endpoint", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.endpoints[e.ID]; taken {
		return domain.ErrWebhookEndpointNameTaken
	}
	for _, other := range s.endpoints {
		o := other.endpoint
		if o.NamespaceID != e.NamespaceID {
			continue
		}
		if o.App == e.App && o.URL == e.URL {
			return domain.ErrWebhookEndpointURLTaken
		}
		if e.Name != "" && o.Name == e.Name {
			return domain.ErrWebhookEndpointNameTaken
		}
	}
	e.CreatedAt, e.UpdatedAt = pgTime(e.CreatedAt), pgTime(e.UpdatedAt)
	e.SecretEnc, e.PreviousSecretEnc, e.EventTypes = bytes.Clone(e.SecretEnc), bytes.Clone(e.PreviousSecretEnc), nil
	e.PreviousSecretExpiresAt, e.FailingSince = pgTimePtr(e.PreviousSecretExpiresAt), pgTimePtr(e.FailingSince)
	e.Throttle = domain.WebhookThrottle{Delay: e.Throttle.Delay.Truncate(time.Millisecond), Until: pgTimePtr(e.Throttle.Until), ChangedAt: pgTimePtr(e.Throttle.ChangedAt)}
	s.endpoints[e.ID] = &endpointRow{endpoint: e, kinds: kinds}
	return nil
}

func (s *StateStore) ListWebhookEndpoints(_ context.Context, namespaceID string) ([]domain.WebhookEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listEndpoints(namespaceID)
}

func (s *StateStore) listEndpoints(namespaceID string) ([]domain.WebhookEndpoint, error) {
	var out []domain.WebhookEndpoint
	for _, row := range s.endpoints {
		if row.endpoint.NamespaceID != namespaceID {
			continue
		}
		e, err := row.read()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b domain.WebhookEndpoint) int { return newestFirst(a.CreatedAt, b.CreatedAt, a.ID, b.ID) })
	return out, nil
}

func (s *StateStore) ListEndpointsForEvent(_ context.Context, namespaceID, app string, eventType domain.WebhookEventType) ([]domain.WebhookEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all, err := s.listEndpoints(namespaceID)
	if err != nil {
		return nil, err
	}
	var out []domain.WebhookEndpoint
	for _, e := range all {
		if e.Subscribes(app, eventType) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *StateStore) GetWebhookEndpoint(_ context.Context, id string) (domain.WebhookEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.endpoints[id]
	if !ok {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	return row.read()
}

type deliveryRow struct {
	delivery domain.WebhookDelivery
}

func (d *deliveryRow) read() domain.WebhookDelivery {
	out := d.delivery
	out.Payload = cloneJSON(d.delivery.Payload)
	out.NextAttemptAt, out.LeaseExpiresAt = cloneTime(d.delivery.NextAttemptAt), cloneTime(d.delivery.LeaseExpiresAt)
	out.LastStatusCode = 0
	return out
}

func (d *deliveryRow) due(asOf time.Time) bool {
	dl := d.delivery
	awaiting := dl.Status == domain.DeliveryPending || dl.Status == domain.DeliveryFailed
	nextDue := dl.NextAttemptAt == nil || !dl.NextAttemptAt.After(asOf)
	return (awaiting && nextDue) || d.leaseExpired(asOf)
}

func (d *deliveryRow) leaseExpired(asOf time.Time) bool {
	dl := d.delivery
	return dl.Status == domain.DeliveryDelivering && dl.LeaseExpiresAt != nil && !dl.LeaseExpiresAt.After(asOf)
}

func (s *StateStore) EnqueueWebhookDelivery(_ context.Context, d domain.WebhookDelivery) (bool, error) {
	if err := requireNamespace(d.NamespaceID); err != nil {
		return false, err
	}
	if len(d.Payload) == 0 {
		d.Payload = json.RawMessage("{}")
	}
	payload, err := jsonColumn(d.Payload)
	if err != nil {
		return false, wrap("enqueue webhook delivery", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.deliveries[d.ID]; taken {
		return false, nil
	}
	d.Payload, d.LastStatusCode = payload, 0
	d.NextAttemptAt, d.LeaseExpiresAt = pgTimePtr(d.NextAttemptAt), pgTimePtr(d.LeaseExpiresAt)
	d.CreatedAt, d.UpdatedAt = pgTime(d.CreatedAt), pgTime(d.UpdatedAt)
	s.deliveries[d.ID] = &deliveryRow{delivery: d}
	return true, nil
}

// ClaimDueWebhookDeliveries mirrors the ranked claim: due rows in due order, no endpoint
// past its in-flight cap, and the first claimable row of every namespace before the second
// of any.
func (s *StateStore) ClaimDueWebhookDeliveries(_ context.Context, in domain.ClaimWebhookDeliveriesInput) ([]domain.WebhookDelivery, error) {
	now := pgTime(in.Now)
	s.mu.Lock()
	defer s.mu.Unlock()
	inFlight := map[string]int{}
	var due []*deliveryRow
	for _, d := range s.deliveries {
		live := d.delivery.Status == domain.DeliveryDelivering && d.delivery.LeaseExpiresAt != nil && d.delivery.LeaseExpiresAt.After(now)
		if live && d.delivery.EndpointID != "" {
			inFlight[d.delivery.EndpointID]++
		}
		if d.due(now) {
			due = append(due, d)
		}
	}
	slices.SortFunc(due, func(a, b *deliveryRow) int { return compareDue(a.delivery, b.delivery) })
	namespaceRank := map[string]int{}
	endpointRank := map[string]int{}
	type ranked struct {
		row  *deliveryRow
		rank int
	}
	var picked []ranked
	for _, d := range due {
		endpointRank[d.delivery.EndpointID]++
		endpoint := d.delivery.EndpointID
		if endpoint != "" && !s.endpointTakes(endpoint, inFlight[endpoint]+endpointRank[endpoint], in, now) {
			continue
		}
		namespaceRank[d.delivery.NamespaceID]++
		picked = append(picked, ranked{row: d, rank: namespaceRank[d.delivery.NamespaceID]})
	}
	slices.SortStableFunc(picked, func(a, b ranked) int { return a.rank - b.rank })
	if len(picked) > in.Limit {
		picked = picked[:max(in.Limit, 0)]
	}
	expiry := now.Add(in.Lease)
	out := make([]domain.WebhookDelivery, 0, len(picked))
	for _, p := range picked {
		d := &p.row.delivery
		d.Status, d.LeaseOwner, d.LeaseExpiresAt, d.UpdatedAt = domain.DeliveryDelivering, in.Owner, &expiry, now
		out = append(out, p.row.read())
	}
	return out, nil
}

// endpointTakes mirrors the claim's per-endpoint rule: within the cap, one while throttled,
// none before the pause ends; an endpoint with no row has no throttle.
func (s *StateStore) endpointTakes(id string, wouldHold int, in domain.ClaimWebhookDeliveriesInput, now time.Time) bool {
	row, ok := s.endpoints[id]
	if !ok {
		return wouldHold <= in.EndpointConcurrency
	}
	throttle := row.endpoint.Throttle
	if throttle.Until != nil && throttle.Until.After(now) {
		return false
	}
	if throttle.Active() {
		return wouldHold <= 1
	}
	return wouldHold <= in.EndpointConcurrency
}

func compareDue(a, b domain.WebhookDelivery) int {
	if c := dueAt(a).Compare(dueAt(b)); c != 0 {
		return c
	}
	return -newestFirst(a.CreatedAt, b.CreatedAt, a.ID, b.ID)
}

func dueAt(d domain.WebhookDelivery) time.Time {
	if d.NextAttemptAt != nil {
		return *d.NextAttemptAt
	}
	return d.CreatedAt
}

func (s *StateStore) RecordWebhookEndpointOutcome(_ context.Context, id string, succeeded bool, at time.Time) (*time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.endpoints[id]
	if !ok {
		return nil, domain.ErrWebhookEndpointNotFound
	}
	switch {
	case succeeded:
		row.endpoint.FailingSince = nil
	case row.endpoint.FailingSince == nil:
		row.endpoint.FailingSince = pgTimePtr(&at)
	}
	return cloneTime(row.endpoint.FailingSince), nil
}

func (s *StateStore) ThrottleWebhookEndpoint(_ context.Context, id string, policy domain.WebhookThrottlePolicy, answer domain.WebhookThrottleAnswer) (domain.WebhookThrottle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.endpoints[id]
	if !ok {
		return domain.WebhookThrottle{}, domain.ErrWebhookEndpointNotFound
	}
	answer.SentAt, answer.At = pgTime(answer.SentAt), pgTime(answer.At)
	next := policy.Next(row.endpoint.Throttle, answer)
	next.Delay = next.Delay.Truncate(time.Millisecond)
	next.Until, next.ChangedAt = pgTimePtr(next.Until), pgTimePtr(next.ChangedAt)
	row.endpoint.Throttle = next
	return cloneThrottle(next), nil
}

func cloneThrottle(t domain.WebhookThrottle) domain.WebhookThrottle {
	t.Until, t.ChangedAt = cloneTime(t.Until), cloneTime(t.ChangedAt)
	return t
}

func (s *StateStore) DisableWebhookEndpoint(_ context.Context, id string, reason domain.WebhookDisabledReason, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.endpoints[id]
	if !ok {
		return domain.ErrWebhookEndpointNotFound
	}
	row.endpoint.Enabled, row.endpoint.DisabledReason, row.endpoint.UpdatedAt = false, reason, pgTime(at)
	return nil
}

func (s *StateStore) SettleWebhookDelivery(_ context.Context, id, owner string, status domain.DeliveryStatus, attempts int, nextAttemptAt *time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.deliveries[id]
	if !ok {
		return domain.ErrWebhookDeliveryNotFound
	}
	if d.delivery.Status != domain.DeliveryDelivering || d.delivery.LeaseOwner != owner {
		return domain.ErrWebhookDeliveryLeaseLost
	}
	d.delivery.Status, d.delivery.Attempts, d.delivery.NextAttemptAt = status, attempts, pgTimePtr(nextAttemptAt)
	d.delivery.LeaseOwner, d.delivery.LeaseExpiresAt, d.delivery.UpdatedAt = "", nil, s.now()
	return nil
}

type attemptRow struct {
	attempt domain.WebhookDeliveryAttempt
}

func (a *attemptRow) read() domain.WebhookDeliveryAttempt {
	out := a.attempt
	out.RequestHeaders, out.ResponseHeaders = headerMap(a.attempt.RequestHeaders), headerMap(a.attempt.ResponseHeaders)
	return out
}

// headerMap reads an empty header set back as nil, as the '{}' column default does.
func headerMap(h map[string]string) map[string]string {
	if len(h) == 0 {
		return nil
	}
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out
}

func (s *StateStore) RecordWebhookAttempt(_ context.Context, a domain.WebhookDeliveryAttempt) error {
	if err := requireNamespace(a.NamespaceID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.deliveries[a.DeliveryID]; !ok {
		return wrap("record webhook attempt", errMissingParent)
	}
	if _, taken := s.attempts[a.ID]; taken {
		return wrap("record webhook attempt", errDuplicateKey)
	}
	a.CreatedAt, a.RequestBytes = pgTime(a.CreatedAt), 0
	a.RequestHeaders, a.ResponseHeaders = headerMap(a.RequestHeaders), headerMap(a.ResponseHeaders)
	s.attempts[a.ID] = &attemptRow{attempt: a}
	return nil
}

func (s *StateStore) attemptsOf(deliveryID string) []domain.WebhookDeliveryAttempt {
	var out []domain.WebhookDeliveryAttempt
	for _, a := range s.attempts {
		if a.attempt.DeliveryID == deliveryID {
			out = append(out, a.read())
		}
	}
	slices.SortFunc(out, func(a, b domain.WebhookDeliveryAttempt) int {
		if a.Attempt != b.Attempt {
			return a.Attempt - b.Attempt
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

func (s *StateStore) ListWebhookDeliveries(_ context.Context, opts domain.ListWebhookDeliveriesOptions) ([]domain.WebhookDelivery, error) {
	cursorAt := pgTime(opts.CursorCreatedAt)
	useCursor := opts.CursorID != "" && !opts.CursorCreatedAt.IsZero()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.WebhookDelivery
	for _, row := range s.deliveries {
		d := row.delivery
		inScope := d.NamespaceID == opts.NamespaceID
		statusOK := opts.Status == "" || d.Status == opts.Status
		appOK := opts.App == "" || d.App == opts.App
		endpointOK := opts.EndpointID == "" || d.EndpointID == opts.EndpointID
		eventTypeOK := opts.EventType == "" || d.EventType == opts.EventType
		afterCursor := !useCursor || newestFirst(d.CreatedAt, cursorAt, d.ID, opts.CursorID) > 0
		if inScope && statusOK && appOK && endpointOK && eventTypeOK && afterCursor {
			listed := row.read()
			if attempts := s.attemptsOf(d.ID); len(attempts) > 0 {
				listed.LastStatusCode = attempts[len(attempts)-1].StatusCode
			}
			out = append(out, listed)
		}
	}
	slices.SortFunc(out, func(a, b domain.WebhookDelivery) int { return newestFirst(a.CreatedAt, b.CreatedAt, a.ID, b.ID) })
	return limitRows(out, clampLimit(opts.Limit, defaultWebhookDeliveryLimit, maxWebhookDeliveryLimit)), nil
}

func (s *StateStore) GetWebhookDelivery(_ context.Context, id string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.deliveries[id]
	if !ok {
		return domain.WebhookDelivery{}, nil, domain.ErrWebhookDeliveryNotFound
	}
	return d.read(), s.attemptsOf(id), nil
}

// RecordWebhookSourceDelivery is not part of domain.StateStore: it is the inbound log
// writer, kept here so the retention and purge cases have rows to delete.
func (s *StateStore) RecordWebhookSourceDelivery(_ context.Context, d domain.WebhookSourceDelivery, first domain.WebhookSourceDeliveryAttempt) error {
	if err := requireNamespace(d.NamespaceID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.sourceAttempts[first.ID]; taken {
		return wrap("insert webhook source delivery attempt", errDuplicateKey)
	}
	_, exists := s.sourceDeliveries[d.ID]
	if !exists && first.DeliveryID != d.ID {
		if _, parent := s.sourceDeliveries[first.DeliveryID]; !parent {
			return wrap("insert webhook source delivery attempt", errMissingParent)
		}
	}
	if !exists {
		d.RequestBody = bytes.Clone(d.RequestBody)
		d.CreatedAt, d.UpdatedAt = pgTime(d.CreatedAt), pgTime(d.UpdatedAt)
		s.sourceDeliveries[d.ID] = d
	}
	first.CreatedAt = pgTime(first.CreatedAt)
	s.sourceAttempts[first.ID] = first
	return nil
}
