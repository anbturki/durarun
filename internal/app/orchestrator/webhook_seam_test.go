package orchestrator_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

type sentWebhook struct {
	deliveryID string
	url        string
	payload    string
	endpointID string
	eventType  string
}

type terminalNote struct {
	kind domain.DeliveryEventKind
	step string
}

type captureNotifier struct {
	sends     []sentWebhook
	terminals []terminalNote
	sendErr   error
}

func (c *captureNotifier) EnqueueSend(_ context.Context, _ domain.Run, send domain.WebhookSend) (bool, error) {
	if c.sendErr != nil {
		return false, c.sendErr
	}
	c.sends = append(c.sends, sentWebhook{send.DeliveryID, send.URL, string(send.Data), send.EndpointID, send.Type})
	return true, nil
}

func (c *captureNotifier) NotifyRunTerminal(_ context.Context, _ domain.Run, kind domain.DeliveryEventKind, step string, _ *protocol.StepError, _ json.RawMessage) {
	c.terminals = append(c.terminals, terminalNote{kind, step})
}

func webhookOp(name, url string, data json.RawMessage) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpWebhook, ID: protocol.HashStepID(name), Name: name, WebhookURL: url, Data: data}
}

func skipOp(name string) protocol.Opcode {
	return protocol.Opcode{Op: protocol.OpSkip, ID: protocol.HashStepID(name), Name: name}
}

func sawTerminal(n *captureNotifier, kind domain.DeliveryEventKind, step string) bool {
	for _, tn := range n.terminals {
		if tn.kind == kind && tn.step == step {
			return true
		}
	}
	return false
}

// TestStepTerminalNotifies: a settled step fires its terminal step-outcome webhook
// kind (step.succeeded on success, step.skipped on a skip) carrying the step name,
// alongside the run's own terminal notification.
func TestStepTerminalNotifies(t *testing.T) {
	ctx := context.Background()

	t.Run("succeeded step fires step.succeeded", func(t *testing.T) {
		store := openSeeded(t, ctx)
		n := &captureNotifier{}
		orch := orchWithNotifier(store, newBatchRunner("done", []protocol.Opcode{runOp("charge-card", "ok")}), n)
		if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
			t.Fatalf("outcome = %v, want Done", out.Kind)
		}
		if !sawTerminal(n, domain.EventStepSucceeded, "charge-card") {
			t.Fatalf("terminals = %+v, want a step.succeeded for charge-card", n.terminals)
		}
	})

	t.Run("skipped step fires step.skipped", func(t *testing.T) {
		store := openSeeded(t, ctx)
		n := &captureNotifier{}
		orch := orchWithNotifier(store, newBatchRunner("done", []protocol.Opcode{skipOp("legacy-path")}), n)
		if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
			t.Fatalf("outcome = %v, want Done", out.Kind)
		}
		if !sawTerminal(n, domain.EventStepSkipped, "legacy-path") {
			t.Fatalf("terminals = %+v, want a step.skipped for legacy-path", n.terminals)
		}
	})
}

func orchWithNotifier(store *sqlstore.Store, runner domain.RunnerClient, n orchestrator.WebhookNotifier) *orchestrator.Orchestrator {
	return orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Dispatcher: &captureDispatcher{},
		Webhooks: n, Log: quietLog(),
	})
}

// TestApplyWebhookEnqueuesOnceAndRecordsStep: a ctx.webhook.send opcode enqueues
// exactly one custom delivery and records its step, so a replay pass (memo hit)
// never re-enqueues, and the run still succeeds.
func TestApplyWebhookEnqueuesOnceAndRecordsStep(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	n := &captureNotifier{}
	runner := newBatchRunner("done", []protocol.Opcode{webhookOp("notify-partner", "https://partner.example/hook", json.RawMessage(`{"x":1}`))})
	orch := orchWithNotifier(store, runner, n)

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("status = %s, want succeeded", run.Status)
	}
	if len(n.sends) != 1 {
		t.Fatalf("EnqueueSend called %d times, want 1 (replay must not re-enqueue)", len(n.sends))
	}
	if n.sends[0].url != "https://partner.example/hook" || n.sends[0].payload != `{"x":1}` {
		t.Fatalf("send = %+v, want the opcode url and data", n.sends[0])
	}
	if steps := stepsNamed(t, ctx, store, "notify-partner"); len(steps) != 1 || steps[0].Status != domain.StepSucceeded {
		t.Fatalf("webhook step = %+v, want one succeeded row", steps)
	}
	// The run's success fans out a run.succeeded lifecycle notification too.
	var sawSucceeded bool
	for _, tn := range n.terminals {
		if tn.kind == domain.EventRunSucceeded {
			sawSucceeded = true
		}
	}
	if !sawSucceeded {
		t.Fatalf("terminals = %+v, want a run.succeeded notification", n.terminals)
	}
}

// A send to a registered endpoint passes the endpoint and the envelope type through, under
// the same deterministic delivery id a URL send gets.
func TestApplyWebhookSendsToAnEndpoint(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	n := &captureNotifier{}
	op := protocol.Opcode{
		Op: protocol.OpWebhook, ID: protocol.HashStepID("tell-erp"), Name: "tell-erp",
		WebhookEndpointID: "ep-1", WebhookType: "order.shipped", Data: json.RawMessage(`{"id":7}`),
	}
	orch := orchWithNotifier(store, newBatchRunner("done", []protocol.Opcode{op}), n)
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}
	if len(n.sends) != 1 {
		t.Fatalf("sends = %+v, want one", n.sends)
	}
	got := n.sends[0]
	if got.endpointID != "ep-1" || got.eventType != "order.shipped" || got.url != "" || got.payload != `{"id":7}` || got.deliveryID == "" {
		t.Fatalf("send = %+v", got)
	}
	steps := stepsNamed(t, ctx, store, "tell-erp")
	var input map[string]any
	if len(steps) != 1 || json.Unmarshal(steps[0].Input, &input) != nil || input["endpointId"] != "ep-1" || input["type"] != "order.shipped" {
		t.Fatalf("step = %+v, want its input to name the endpoint and type", steps)
	}
}

// A refused send fails its step, and so the run, with the refusal as the message.
func TestARefusedWebhookSendFailsTheStep(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	refusal := fmt.Errorf("%w: endpoint not found", domain.ErrWebhookSendRefused)
	n := &captureNotifier{sendErr: refusal}
	op := protocol.Opcode{Op: protocol.OpWebhook, ID: protocol.HashStepID("tell-erp"), Name: "tell-erp", WebhookEndpointID: "nope"}
	orch := orchWithNotifier(store, newBatchRunner("done", []protocol.Opcode{op}), n)
	drive(t, ctx, orch, "run-1")
	run := mustGetRun(t, ctx, store, "run-1")
	if run.Status != domain.RunFailed || run.Error == nil || run.Error.Code != string(domain.RunFailureStepFailed) || run.Error.Message != refusal.Error() {
		t.Fatalf("run = %s %+v, want failed step_failed with the refusal", run.Status, run.Error)
	}
	if steps := stepsNamed(t, ctx, store, "tell-erp"); len(steps) != 1 || steps[0].Status != domain.StepFailed {
		t.Fatalf("step = %+v, want one failed row", steps)
	}
}

// A store failure is not a refusal: the pass errors and is retried, the step not recorded.
func TestAWebhookSendStoreFailureRetriesThePass(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	n := &captureNotifier{sendErr: errors.New("connection reset")}
	orch := orchWithNotifier(store, newBatchRunner("done", []protocol.Opcode{webhookOp("notify", "https://partner.example/hook", nil)}), n)
	if _, err := orch.RunOnce(ctx, "run-1"); err == nil {
		t.Fatal("a store failure was swallowed")
	}
	if steps := stepsNamed(t, ctx, store, "notify"); len(steps) != 0 {
		t.Fatalf("steps = %+v, want none recorded", steps)
	}
}
