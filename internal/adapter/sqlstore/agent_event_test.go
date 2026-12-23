package sqlstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// agentEvents reads back a run's agent_event rows, decoded, in seq order.
func agentEvents(t *testing.T, store *sqlstore.Store, runID string) []domain.AgentEventPayload {
	t.Helper()
	frames, err := store.ListRunTimeline(context.Background(), domain.ListRunTimelineOptions{RunID: runID})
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

func TestAppendAgentEventTenantScopedAndOrdered(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "r1", NamespaceID: "ns-a", WorkflowName: "wf", App: "demo", Input: []byte(`{}`)}); err != nil {
			t.Fatalf("create run: %v", err)
		}

		iter := 0
		tokensIn, tokensOut := 1200, 0
		cost := 0.0042
		if err := store.AppendAgentEvent(ctx, "ns-a", "r1", domain.AgentEventPayload{
			Event: "turn.started", Step: "triage:iter:0", Attempt: 1, Agent: "triage", Iteration: &iter,
		}); err != nil {
			t.Fatalf("append turn.started: %v", err)
		}
		if err := store.AppendAgentEvent(ctx, "ns-a", "r1", domain.AgentEventPayload{
			Event: "turn.finished", Step: "triage:iter:0", Attempt: 1, Agent: "triage", Iteration: &iter,
			Model: "claude-opus-5", TokensIn: &tokensIn, TokensOut: &tokensOut, Cost: &cost, LatencyMs: 913,
		}); err != nil {
			t.Fatalf("append turn.finished: %v", err)
		}

		// Another tenant's run id, or a missing one, is dropped as not-found (no existence
		// leak) and appends nothing - the same scoping AppendAIChunk holds.
		if err := store.AppendAgentEvent(ctx, "ns-b", "r1", domain.AgentEventPayload{Event: "turn.started", Agent: "leak"}); !errors.Is(err, domain.ErrRunNotFound) {
			t.Fatalf("cross-namespace append = %v, want ErrRunNotFound", err)
		}
		if err := store.AppendAgentEvent(ctx, "ns-a", "ghost", domain.AgentEventPayload{Event: "turn.started", Agent: "x"}); !errors.Is(err, domain.ErrRunNotFound) {
			t.Fatalf("missing-run append = %v, want ErrRunNotFound", err)
		}

		events := agentEvents(t, store, "r1")
		if len(events) != 2 {
			t.Fatalf("agent_event rows = %d, want 2 (cross-namespace + missing dropped)", len(events))
		}
		if events[0].Event != "turn.started" || events[0].Agent != "triage" || events[0].Iteration == nil || *events[0].Iteration != 0 {
			t.Fatalf("event 0 = %+v", events[0])
		}
		if events[1].Cost == nil || *events[1].Cost != 0.0042 || events[1].Model != "claude-opus-5" {
			t.Fatalf("event 1 = %+v", events[1])
		}
	})
}

// Why the metering axes are pointers, asserted on the stored JSON's keys rather than the
// decoded struct - a struct-level check cannot tell the two designs apart, because the
// assertion's own shape changes with the field's type. turn.started meters nothing and
// must omit the key; a turn served from the inference cache spends a real zero and must
// carry it. Under a plain int with omitempty both rows omit it, and a cache hit becomes
// indistinguishable from an unmetered turn.
//
// Key presence, never a substring of the payload: Postgres re-serializes JSONB with its
// own key order and spacing, so a byte match fails for data that is in fact identical.
func TestAgentEventMeteringDistinguishesZeroFromAbsent(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		zero := 0
		if err := store.AppendAgentEvent(ctx, domain.DefaultNamespaceID, "r1", domain.AgentEventPayload{Event: "turn.started", Agent: "a"}); err != nil {
			t.Fatalf("append turn.started: %v", err)
		}
		if err := store.AppendAgentEvent(ctx, domain.DefaultNamespaceID, "r1", domain.AgentEventPayload{Event: "turn.finished", Agent: "a", TokensOut: &zero}); err != nil {
			t.Fatalf("append turn.finished: %v", err)
		}

		frames, err := store.ListRunTimeline(ctx, domain.ListRunTimelineOptions{RunID: "r1"})
		if err != nil {
			t.Fatalf("list timeline: %v", err)
		}
		var keyed []map[string]json.RawMessage
		for _, f := range frames {
			if f.Kind != domain.TimelineKindAgentEvent {
				continue
			}
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(f.Payload, &obj); err != nil {
				t.Fatalf("decode agent event: %v", err)
			}
			keyed = append(keyed, obj)
		}
		if len(keyed) != 2 {
			t.Fatalf("agent_event rows = %d, want 2", len(keyed))
		}
		if _, present := keyed[0]["tokensOut"]; present {
			t.Fatalf("turn.started payload carries tokensOut: %v", keyed[0])
		}
		metered, present := keyed[1]["tokensOut"]
		if !present || string(metered) != "0" {
			t.Fatalf("turn.finished lost its metered zero: present=%v value=%s", present, metered)
		}
	})
}

// The namespace-wide transition stream stays bounded: agent_event is a per-run kind, like
// log and ai_chunk, and must never join the firehose's closed set.
func TestAgentEventReplayIsIdempotent(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "r1")

		// The same event, reported again by a later pass over the same committed turn.
		event := domain.AgentEventPayload{Event: "turn.started", Step: "triage:iter:0", Attempt: 1, Agent: "triage"}
		for range 3 {
			if err := store.AppendAgentEvent(ctx, domain.DefaultNamespaceID, "r1", event); err != nil {
				t.Fatalf("append: %v", err)
			}
		}
		// A retry is a genuinely new execution, so its events belong beside the first
		// attempt's rather than being folded into them.
		retried := event
		retried.Attempt = 2
		if err := store.AppendAgentEvent(ctx, domain.DefaultNamespaceID, "r1", retried); err != nil {
			t.Fatalf("append retry: %v", err)
		}

		if rows := agentEvents(t, store, "r1"); len(rows) != 2 {
			t.Fatalf("agent_event rows = %d, want 2 (three passes deduped, one retry kept)", len(rows))
		}
	})
}

func TestAgentEventIsNotATransitionKind(t *testing.T) {
	for _, k := range domain.TransitionTimelineKinds {
		if k == domain.TimelineKindAgentEvent {
			t.Fatalf("agent_event must stay off the namespace-wide transition stream")
		}
	}
}
