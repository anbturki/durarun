package connectgw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/runnerclient"
	"github.com/anbturki/durarun/protocol"
)

var errConnClosed = errors.New("runner connection closed")

// client routes a conn:// invoke to the matching live socket, sends the request,
// and awaits the correlated result. It implements domain.RunnerClient.
type client struct {
	reg           *registry
	idgen         domain.IDGen
	invokeTimeout time.Duration
}

var _ domain.RunnerClient = (*client)(nil)

// notConnected is the answer when this engine holds no socket for the endpoint. It
// carries ErrRunnerUnreachable so the orchestrator waits for the socket to come back
// instead of spending the transient budget: a runner's own 503 means it answered badly,
// this means it did not answer at all, and the HTTP status cannot tell them apart.
// The RunnerError is still wrapped so the existing Retriable() check keeps matching.
func notConnected(reason string) error {
	return fmt.Errorf("%w: %w", domain.ErrRunnerUnreachable,
		&runnerclient.RunnerError{Status: http.StatusServiceUnavailable, Body: reason})
}

// Invoke sends the request over the runner's live socket. namespaceID is accepted for the
// RunnerClient port but unused: the connection transport carries no invoke signature - the
// runner authenticates once at the WebSocket upgrade with its API key.
func (cl *client) Invoke(ctx context.Context, _ /* namespaceID */ string, runnerURL string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	connID := strings.TrimPrefix(runnerURL, domain.RunnerConnScheme)

	if cl.invokeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cl.invokeTimeout)
		defer cancel()
	}

	status, body, err := cl.invokeLocal(ctx, connID, req)
	if err != nil {
		return protocol.InvokeResult{}, err
	}
	return runnerclient.DecodeResult(status, body)
}

// invokeLocal sends over a socket this instance holds and returns the runner's raw reply.
func (cl *client) invokeLocal(ctx context.Context, connID string, req protocol.InvokeRequest) (int, json.RawMessage, error) {
	c := cl.reg.get(connID)
	if c == nil {
		return 0, nil, notConnected("runner not connected")
	}
	if c.draining.Load() {
		return 0, nil, notConnected("runner draining")
	}
	if err := c.acquire(ctx); err != nil {
		return 0, nil, err
	}
	defer c.release()

	payload, err := json.Marshal(req)
	if err != nil {
		return 0, nil, fmt.Errorf("encode invoke: %w", err)
	}

	id := cl.idgen.NewID()
	ch := c.addPending(id)
	defer c.removePending(id)

	if err := c.write(ctx, Envelope{Type: msgInvoke, ID: id, Payload: payload}); err != nil {
		return 0, nil, notConnected("send invoke: " + err.Error())
	}

	select {
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	case reply := <-ch:
		var tooLarge *domain.OutputTooLargeError
		if errors.As(reply.err, &tooLarge) {
			return 0, nil, reply.err
		}
		if reply.err != nil {
			return 0, nil, notConnected(reply.err.Error())
		}
		return reply.status, reply.body, nil
	}
}
