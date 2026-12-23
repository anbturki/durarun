package connectgw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	appregistry "github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/protocol"
)

const (
	defaultHeartbeat = 30 * time.Second
	cleanupTimeout   = 5 * time.Second
	// pongWriteTimeout bounds the reply to an app-level ping so a wedged write on a
	// half-open socket ends the read loop (triggering cleanup) instead of blocking it.
	pongWriteTimeout = 5 * time.Second
	// registerTimeout bounds the hello + runner.register handshake so a client that
	// connects and never registers cannot hold a goroutine and socket open forever
	// (no heartbeat covers the pre-register window).
	registerTimeout = 10 * time.Second
	// touchTimeout bounds the endpoint refresh that follows a pong. It is short because a
	// missed refresh is recoverable - the next heartbeat retries, well inside the stale
	// TTL - while a slow one would delay the ping that detects a dead socket.
	touchTimeout = 5 * time.Second
)

// maxFrameBytes caps an inbound socket frame at the shared wire-message limit; the read
// loop discards a larger frame (readEnvelope) instead of letting coder/websocket's limit
// drop the socket and fail every concurrent invoke on it.
const maxFrameBytes = protocol.MaxMessageBytes

// Registrar records a runner's identity and workflow manifest.
type Registrar interface {
	Register(ctx context.Context, namespaceID string, req protocol.RegisterRequest) error
}

// RunnerStore keeps a connected runner's endpoint row in step with its socket: touched
// while the socket answers, deleted the moment it does not.
//
// There is deliberately no bulk delete here. An earlier version cleared every conn://
// row at startup to drop a dead process's endpoints, which is indistinguishable from
// clearing a live one's: it deregisters the outgoing process's runners partway through
// a rolling deploy. Letting a row expire is the only eviction that can tell the two apart.
type RunnerStore interface {
	DeleteRunner(ctx context.Context, url string) error
	TouchRunner(ctx context.Context, url string) error
	// DrainRunner marks the endpoint draining so dispatch passes it by.
	DrainRunner(ctx context.Context, url string, at time.Time) error
	// Namespace reads the namespace a runner connects into: its suspension and its
	// connection cap.
	Namespace(ctx context.Context, namespaceID string) (domain.Namespace, error)
}

// ChunkAppender records a streamed token delta, or one agent-loop event, on a run's
// timeline. The namespace is the connection's authenticated tenant, so a runner can only
// write into its own runs; a frame naming a run outside it is dropped by the store.
type ChunkAppender interface {
	AppendAIChunk(ctx context.Context, namespaceID, runID string, p domain.AIChunkPayload) error
	AppendAgentEvent(ctx context.Context, namespaceID, runID string, p domain.AgentEventPayload) error
}

// Deps are the gateway's collaborators.
type Deps struct {
	Registrar       Registrar
	Store           RunnerStore
	Chunks          ChunkAppender
	IDGen           domain.IDGen
	Log             *slog.Logger
	Heartbeat       time.Duration
	InvokeTimeout   time.Duration
	RegisterTimeout time.Duration
	// RevokedKeyTTL is how long a key closed for revocation stays refused: the longest a
	// credential issued for it can be honoured. Required.
	RevokedKeyTTL time.Duration
	Now           func() time.Time
}

// Hub accepts runner WebSocket connections and routes invokes to them.
type Hub struct {
	reg             *registry
	registrar       Registrar
	store           RunnerStore
	chunks          ChunkAppender
	idgen           domain.IDGen
	log             *slog.Logger
	heartbeat       time.Duration
	invokeTimeout   time.Duration
	registerTimeout time.Duration
	revoked         *revokedKeys
	now             func() time.Time
}

func New(d Deps) *Hub {
	hb := d.Heartbeat
	if hb <= 0 {
		hb = defaultHeartbeat
	}
	rt := d.RegisterTimeout
	if rt <= 0 {
		rt = registerTimeout
	}
	revokedTTL := d.RevokedKeyTTL
	if revokedTTL <= 0 {
		panic("connectgw: Deps.RevokedKeyTTL is required")
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	return &Hub{
		reg:             newRegistry(),
		registrar:       d.Registrar,
		store:           d.Store,
		chunks:          d.Chunks,
		idgen:           d.IDGen,
		log:             d.Log,
		heartbeat:       hb,
		invokeTimeout:   d.InvokeTimeout,
		registerTimeout: rt,
		revoked:         newRevokedKeys(revokedTTL, now),
		now:             now,
	}
}

// Client returns the RunnerClient that routes conn:// invokes to this instance's live
// sockets.
func (g *Hub) Client() domain.RunnerClient {
	return &client{
		reg:           g.reg,
		idgen:         g.idgen,
		invokeTimeout: g.invokeTimeout,
	}
}

// Handler upgrades GET /connect to a WebSocket and serves the connection until it
// closes. It clears this connection's write deadline so the server-wide
// WriteTimeout (which protects the HTTP API) never kills the long-lived socket;
// the WS library applies its own per-message deadlines via context.
//
// The runner was admitted by the admission credential the connect listener checked on this
// upgrade; there is no request-signature check because the runner dials out and the
// engine pushes invokes back over the established socket, so engine-origin integrity
// rests on that TLS channel, not per-frame HMAC.
func (g *Hub) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.SetWriteDeadline(time.Time{})
		_ = rc.SetReadDeadline(time.Time{})

		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{Subprotocol}})
		if err != nil {
			g.log.Warn("connect upgrade failed", "err", err)
			return
		}
		g.serve(r.Context(), namespaceFrom(r), keyIDFrom(r.Context()), ws)
	}
}

// namespaceFrom is the connecting runner's namespace, the namespace the listener's gateway
// token named.
func namespaceFrom(r *http.Request) string { return domain.NamespaceFromContext(r.Context()) }

func (g *Hub) serve(ctx context.Context, namespace, keyID string, ws *websocket.Conn) {
	ws.SetReadLimit(maxFrameBytes)
	if g.revoked.has(namespace, keyID) {
		g.refuseRevoked(ws, namespace)
		return
	}

	reg, err := g.handshake(ctx, ws)
	if err != nil {
		g.log.Warn("connect handshake failed", "err", err)
		_ = ws.Close(websocket.StatusProtocolError, closeReason(err))
		return
	}
	maxConnections, refused := g.admitNamespace(ctx, namespace)
	if refused == nil {
		refused = checkRegistration(reg)
	}
	if refused != nil {
		g.log.Info("connect refused", "app", reg.App, "reason", refused.reason)
		_ = ws.Close(refused.status, closeReason(errors.New(refused.reason)))
		return
	}

	connID := g.idgen.NewID()
	url := domain.RunnerConnScheme + connID

	// The socket joins the routing table before its endpoint row is published, and that
	// order is load-bearing: registration is what makes the runner resolvable, so
	// publishing first leaves a window where a dispatch resolves this URL and finds no
	// socket behind it. That answers a retriable 503, spending the run's transient budget
	// on a runner that was about to be ready.
	c := newConn(connIdentity{
		id: connID, namespace: namespace, keyID: keyID, app: reg.App, runner: reg.Runner, url: url,
		maxConcurrency: reg.MaxConcurrency, connectedAt: g.now(),
	}, ws)
	if !g.reg.putWithin(c, maxConnections) {
		limit := refuse(websocket.StatusTryAgainLater, CloseConnectionLimitReached, "")
		_ = ws.Close(limit.status, limit.reason)
		return
	}
	// Re-read after joining the table: CloseByKey records the key before it closes the
	// table's sockets, so a revocation racing this registration is seen by one side or
	// the other.
	if g.revoked.has(namespace, keyID) {
		g.reg.remove(c.id)
		g.refuseRevoked(ws, namespace)
		return
	}

	if err := g.registrar.Register(ctx, namespace, protocol.RegisterRequest{
		App: reg.App, Runner: reg.Runner, URL: url,
		Runtime: reg.Runtime, Language: reg.Language, SDKName: reg.SDKName, Version: reg.Version,
		Framework: reg.Framework, Region: reg.Region,
		BuildID: buildIDOf(reg), MaxConcurrency: reg.MaxConcurrency, KeyID: keyID,
		Workflows: reg.Workflows,
	}); err != nil {
		g.closeRegisterFailed(ws, connID, reg.App, err)
		// A registration that failed partway may already have written the endpoint row,
		// so the teardown a disconnect runs is what clears it.
		g.cleanup(c)
		return
	}

	g.touch(ctx, c)

	g.log.Info("runner connected", "connId", connID, "app", reg.App, "runner", reg.Runner, "workflows", len(reg.Workflows))
	defer func() {
		g.cleanup(c)
		g.log.Info("runner disconnected", "connId", c.id, "app", c.app, "runner", c.runner)
	}()

	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()
	go g.heartbeatLoop(hbCtx, c)

	g.readLoop(ctx, namespace, c)
}

// closeRegisterFailed answers a registration the engine refused. A refusal the worker's own
// manifest earned (a cron trigger firing under the namespace's minimum, one that cannot fire,
// more cron triggers than the schedule cap, any other validation failure) is final, since a redial sends the same manifest:
// it closes 1008 naming its cause, logged at Warn as the customer's refusal. Any other
// failure is the engine's own.
func (g *Hub) closeRegisterFailed(ws *websocket.Conn, connID, app string, err error) {
	detail, refused := registerRefusalDetail(err)
	if !refused {
		g.log.Error("connect register failed", "connId", connID, "app", app, "err", err)
		_ = ws.Close(websocket.StatusInternalError, "register failed")
		return
	}
	g.log.Warn("connect register refused", "connId", connID, "app", app, "reason", detail, "err", err)
	closing := refuse(websocket.StatusPolicyViolation, CloseRegisterInvalid, detail)
	_ = ws.Close(closing.status, closing.reason)
}

// registerRefusalDetail is the close detail of a registration the worker's manifest earned.
func registerRefusalDetail(err error) (string, bool) {
	var tooShort *domain.ScheduleIntervalError
	switch {
	case errors.As(err, &tooShort):
		return scheduleIntervalTooShortCode, true
	case errors.Is(err, domain.ErrScheduleLimitReached):
		return quotaExceededCode, true
	case errors.Is(err, appregistry.ErrCronInvalid):
		return cronInvalidDetail, true
	case errors.Is(err, appregistry.ErrInvalid):
		return manifestInvalidDetail, true
	}
	return "", false
}

func (g *Hub) refuseRevoked(ws *websocket.Conn, namespace string) {
	g.log.Info("connect refused", "namespace", namespace, "reason", CloseAPIKeyRevoked)
	_ = ws.Close(websocket.StatusPolicyViolation, string(CloseAPIKeyRevoked))
}

// handshake sends hello and reads the runner.register frame, bounded by
// registerTimeout. It returns the runner's identity + manifest.
func (g *Hub) handshake(ctx context.Context, ws *websocket.Conn) (registerPayload, error) {
	ctx, cancel := context.WithTimeout(ctx, g.registerTimeout)
	defer cancel()

	minV, maxV := protocol.MinVersion, protocol.MaxVersion
	hello, _ := json.Marshal(helloPayload{
		Protocol:           Subprotocol,
		ProtocolVersion:    protocol.Version,
		MinProtocolVersion: &minV,
		MaxProtocolVersion: &maxV,
		HeartbeatMs:        g.heartbeat.Milliseconds(),
	})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgHello, Payload: hello}); err != nil {
		return registerPayload{}, err
	}

	var env Envelope
	if err := wsjson.Read(ctx, ws, &env); err != nil {
		return registerPayload{}, err
	}
	if env.Type != msgRegister {
		return registerPayload{}, fmt.Errorf("expected %q, got %q", msgRegister, env.Type)
	}
	var reg registerPayload
	if err := json.Unmarshal(env.Payload, &reg); err != nil {
		return registerPayload{}, err
	}
	if _, ok := protocol.Negotiate(protocol.MinVersion, protocol.MaxVersion, reg.MinProtocolVersion, reg.MaxProtocolVersion, reg.ProtocolVersion); !ok {
		lo, hi := protocol.PeerRange(reg.MinProtocolVersion, reg.MaxProtocolVersion, reg.ProtocolVersion)
		return registerPayload{}, fmt.Errorf("duraton: no common protocol version (engine speaks %d..%d, runner speaks %d..%d)", protocol.MinVersion, protocol.MaxVersion, lo, hi)
	}
	return reg, nil
}

// closeReason fits a handshake error into a WebSocket close frame, whose UTF-8 reason
// is capped at 123 bytes by RFC 6455 §5.5.1 (control-frame payload). Engine handshake
// errors are ASCII, so a byte-boundary cut cannot split a multi-byte rune.
func closeReason(err error) string {
	const maxReasonBytes = 123
	r := err.Error()
	if len(r) > maxReasonBytes {
		return r[:maxReasonBytes]
	}
	return r
}

// readLoop delivers each invoke.result frame to its waiting Invoke, and appends each
// stream.chunk frame to its run's timeline, until the socket closes (any read error
// ends the loop and triggers cleanup). namespace is the connection's authenticated
// tenant, used to scope chunk appends.
func (g *Hub) readLoop(ctx context.Context, namespace string, c *conn) {
	c.ws.SetReadLimit(maxDiscardedFrameBytes)
	for {
		env, oversize, err := readEnvelope(ctx, c.ws)
		if oversize != nil && !g.failOversize(c, oversize) {
			_ = c.ws.Close(websocket.StatusMessageTooBig, "frame above the message limit")
			return
		}
		if errors.Is(err, errFrameDiscarded) {
			continue
		}
		if err != nil {
			return
		}
		switch env.Type {
		case msgResult:
			var res resultPayload
			if err := json.Unmarshal(env.Payload, &res); err != nil {
				continue
			}
			c.deliver(env.ID, invokeReply{status: res.Status, body: res.Body})
		case msgStreamChunk:
			g.appendChunk(ctx, namespace, c, env.Payload)
		case msgAgentEvent:
			g.appendAgentEvent(ctx, namespace, c, env.Payload)
		case msgPing:
			wctx, cancel := context.WithTimeout(ctx, pongWriteTimeout)
			_ = c.write(wctx, Envelope{Type: msgPong})
			cancel()
		case msgDrain:
			g.drain(ctx, c)
		}
	}
}

// appendChunk records one streamed token delta on its run's timeline. It runs inline
// on the read loop (chunk appends are one small insert, and connect v0 is a single
// in-process node); the async-drain path is a scale concern for the multi-node future
// noted on the message set. A malformed or cross-namespace frame is dropped and logged
// at debug, never closing the socket - streaming is best-effort and must not disrupt
// the invoke/result multiplexing that shares this connection.
func (g *Hub) appendChunk(ctx context.Context, namespace string, c *conn, payload json.RawMessage) {
	if g.chunks == nil {
		return
	}
	var p streamChunkPayload
	if err := json.Unmarshal(payload, &p); err != nil || p.RunID == "" {
		return
	}
	if err := g.chunks.AppendAIChunk(ctx, namespace, p.RunID, domain.AIChunkPayload{
		Step: p.Step, Attempt: p.Attempt, Index: p.Index, Delta: p.Delta, TTFTMs: p.TTFTMs,
	}); err != nil {
		g.log.Debug("drop stream chunk", "connId", c.id, "runId", p.RunID, "err", err)
	}
}

// appendAgentEvent records one agent-loop event on its run's timeline, on the same
// terms as appendChunk. An event name this build does not know is dropped rather than
// stored: the timeline's kind set is a contract with every consumer switching over it,
// so an unrecognised value must never reach a row.
func (g *Hub) appendAgentEvent(ctx context.Context, namespace string, c *conn, payload json.RawMessage) {
	if g.chunks == nil {
		return
	}
	var p agentEventPayload
	if err := json.Unmarshal(payload, &p); err != nil || p.RunID == "" {
		return
	}
	if _, ok := domain.AgentEventKinds[p.Event]; !ok {
		g.log.Debug("drop agent event", "connId", c.id, "runId", p.RunID, "event", p.Event)
		return
	}
	if err := g.chunks.AppendAgentEvent(ctx, namespace, p.RunID, p.AgentEventPayload); err != nil {
		g.log.Debug("drop agent event", "connId", c.id, "runId", p.RunID, "err", err)
	}
}

// heartbeatLoop pings the runner; a failed ping (dead/half-open socket) closes the
// connection, which surfaces as a read error and triggers cleanup. WS-native ping
// needs no SDK cooperation - the runtime auto-replies with pong.
func (g *Hub) heartbeatLoop(ctx context.Context, c *conn) {
	pingTimeout := g.heartbeat / 2
	t := time.NewTicker(g.heartbeat)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, pingTimeout)
			err := c.ws.Ping(pctx)
			cancel()
			if err != nil {
				g.log.Warn("runner heartbeat failed; closing", "connId", c.id, "err", err)
				_ = c.ws.CloseNow()
				return
			}
			g.touch(ctx, c)
		}
	}
}

// touch restates the endpoint's liveness after a pong. A failure is logged and the
// connection kept: the socket just answered, so the runner is demonstrably there, and the
// stale TTL is several heartbeats wide, which is enough for a database blip to pass
// without dropping a healthy runner.
func (g *Hub) touch(ctx context.Context, c *conn) {
	tctx, cancel := context.WithTimeout(ctx, touchTimeout)
	defer cancel()
	if err := g.store.TouchRunner(tctx, c.url); err != nil {
		g.log.Warn("failed to refresh runner endpoint", "connId", c.id, "err", err)
	}
}

// drain stops routing new invokes to c; its in-flight ones finish, and the runner closes
// the socket when they have.
func (g *Hub) drain(ctx context.Context, c *conn) {
	if c.draining.Swap(true) {
		return
	}
	tctx, cancel := context.WithTimeout(ctx, touchTimeout)
	defer cancel()
	if err := g.store.DrainRunner(tctx, c.url, time.Now()); err != nil {
		g.log.Warn("failed to mark runner draining", "connId", c.id, "err", err)
	}
}

func (g *Hub) cleanup(c *conn) {
	g.reg.remove(c.id)
	c.failPending(errConnClosed)
	// The socket's context is over; its runner row still lives in the namespace's store.
	ctx, cancel := context.WithTimeout(domain.ContextWithNamespace(context.Background(), c.namespace), cleanupTimeout)
	defer cancel()
	if err := g.store.DeleteRunner(ctx, c.url); err != nil {
		g.log.Warn("failed to evict runner endpoint", "connId", c.id, "err", err)
	}
	_ = c.ws.CloseNow()
}
