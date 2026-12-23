package connectgw

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// A worker registering a cron trigger under the namespace's minimum interval is refused for
// good, the close naming the problem code, and nothing of it is registered.
func TestRegisteringACronTriggerUnderTheMinimumIntervalIsRefused(t *testing.T) {
	_, store, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{
		{Name: "wf", Triggers: []protocol.Trigger{{Cron: "@every 1s"}}},
	}}, nil)

	var env Envelope
	err := wsjson.Read(ctx, ws, &env)
	var closed websocket.CloseError
	if !errors.As(err, &closed) {
		t.Fatalf("read = %v, want the socket closed", err)
	}
	if closed.Code != websocket.StatusPolicyViolation || closed.Reason != "register_invalid: schedule_interval_too_short" {
		t.Fatalf("closed %d %q, want 1008 register_invalid: schedule_interval_too_short", closed.Code, closed.Reason)
	}
	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "demo", "wf", "r1"); err == nil {
		t.Fatal("a refused registration left its runner registered")
	}
}

// A manifest that fails validation is refused for good like a cron one: 1008, so the worker
// stops redialling the same manifest.
func TestRegisteringAnInvalidManifestIsRefused(t *testing.T) {
	_, _, wsURL := newTestHub(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{
		{Name: "wf", Triggers: []protocol.Trigger{{}}},
	}}, nil)

	var env Envelope
	err := wsjson.Read(ctx, ws, &env)
	var closed websocket.CloseError
	if !errors.As(err, &closed) {
		t.Fatalf("read = %v, want the socket closed", err)
	}
	if closed.Code != websocket.StatusPolicyViolation || closed.Reason != "register_invalid: manifest" {
		t.Fatalf("closed %d %q, want 1008 register_invalid: manifest", closed.Code, closed.Reason)
	}
}
