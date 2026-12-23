package connectgw

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"
)

// agentEventRows reads back every agent_event row on a run, decoded.
func agentEventRows(t *testing.T, store *sqlstore.Store, runID string) []domain.AgentEventPayload {
	t.Helper()
	frames, err := store.ListRunTimeline(context.Background(), domain.ListRunTimelineOptions{RunID: runID, From: 0, Limit: 100})
	if err != nil {
		t.Fatalf("list timeline: %v", err)
	}
	var out []domain.AgentEventPayload
	for _, f := range frames {
		if f.Kind != domain.TimelineKindAgentEvent {
			continue
		}
		var p domain.AgentEventPayload
		if err := json.Unmarshal(f.Payload, &p); err != nil {
			t.Fatalf("decode agent event: %v", err)
		}
		out = append(out, p)
	}
	return out
}

// waitForAgentEvent polls until an event of the given name lands (the append is async
// to the test's write) or fails on timeout.
func waitForAgentEvent(t *testing.T, store *sqlstore.Store, runID, event string) domain.AgentEventPayload {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range agentEventRows(t, store, runID) {
			if p.Event == event {
				return p
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("agent event %q never appeared on run %q timeline", event, runID)
	return domain.AgentEventPayload{}
}

func connectedRunner(t *testing.T, ctx context.Context, runID, namespaceID string) (*sqlstore.Store, *websocket.Conn) {
	t.Helper()
	_, store, wsURL := newTestHub(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: runID, WorkflowName: "wf", App: "demo", NamespaceID: namespaceID}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	ws := fakeRunner(t, ctx, wsURL, registerPayload{App: "demo", Runner: "r1", Workflows: []protocol.RegisterWorkflow{{Name: "wf"}}}, nil)
	waitResolve(t, store, "demo", "r1")
	return store, ws
}

func TestAgentEventAppendsToRunTimeline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, ws := connectedRunner(t, ctx, "run-1", domain.DefaultNamespaceID)

	iter := 2
	tokensIn := 900
	body, _ := json.Marshal(agentEventPayload{
		RunID: "run-1",
		AgentEventPayload: domain.AgentEventPayload{
			Event: "turn.finished", Step: "triage:iter:2", Attempt: 1, Agent: "triage",
			Iteration: &iter, Model: "claude-opus-5", TokensIn: &tokensIn, LatencyMs: 42,
		},
	})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgAgentEvent, Payload: body}); err != nil {
		t.Fatalf("send agent event: %v", err)
	}

	got := waitForAgentEvent(t, store, "run-1", "turn.finished")
	if got.Agent != "triage" || got.Iteration == nil || *got.Iteration != 2 || got.Model != "claude-opus-5" {
		t.Fatalf("agent event = %+v", got)
	}
}

// An event name this build does not know never reaches a row: the timeline's kind set is
// a contract with every consumer switching over it. The socket stays open either way -
// agent events are fire-and-forget and must not disrupt the invoke/result multiplexing
// sharing the connection, so a following good event still lands.
func TestUnknownAgentEventIsDroppedWithoutClosingTheSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, ws := connectedRunner(t, ctx, "run-1", domain.DefaultNamespaceID)

	bogus, _ := json.Marshal(agentEventPayload{
		RunID:             "run-1",
		AgentEventPayload: domain.AgentEventPayload{Event: "turn.exploded", Agent: "triage"},
	})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgAgentEvent, Payload: bogus}); err != nil {
		t.Fatalf("send bogus event: %v", err)
	}
	good, _ := json.Marshal(agentEventPayload{
		RunID:             "run-1",
		AgentEventPayload: domain.AgentEventPayload{Event: "agent.finished", Agent: "triage", StopReason: "stopped", StoppedBy: "wallClock"},
	})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgAgentEvent, Payload: good}); err != nil {
		t.Fatalf("send good event after bogus: %v", err)
	}

	got := waitForAgentEvent(t, store, "run-1", "agent.finished")
	if got.StoppedBy != "wallClock" {
		t.Fatalf("agent.finished = %+v, want stoppedBy=wallClock", got)
	}
	for _, p := range agentEventRows(t, store, "run-1") {
		if p.Event == "turn.exploded" {
			t.Fatalf("an unknown event name was stored: %+v", p)
		}
	}
}

func TestAgentEventCrossNamespaceIsDropped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The run lives in another tenant; the connection is authenticated to the default
	// namespace, so its events must not reach this run.
	store, ws := connectedRunner(t, ctx, "run-other", "tenant-b")

	body, _ := json.Marshal(agentEventPayload{
		RunID:             "run-other",
		AgentEventPayload: domain.AgentEventPayload{Event: "turn.started", Agent: "leak"},
	})
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgAgentEvent, Payload: body}); err != nil {
		t.Fatalf("send agent event: %v", err)
	}

	time.Sleep(200 * time.Millisecond)
	if rows := agentEventRows(t, store, "run-other"); len(rows) > 0 {
		t.Fatalf("a cross-namespace agent event was appended: %+v", rows)
	}
}
