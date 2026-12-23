package orchestrator_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/protocol"
)

// capturingRunner records the wire context of the last invoke and reports the run done.
type capturingRunner struct{ last protocol.RunCtx }

func (r *capturingRunner) Invoke(_ context.Context, _, _ string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	r.last = req.Ctx
	return protocol.InvokeResult{Done: true, Data: []byte(`"ok"`)}, nil
}

// TestInvokeStampsRunTraceparent: the engine wraps each invoke in a span anchored
// to the run's durable trace id, and stamps that span's W3C context onto the wire
// so the runner's spans join the same trace. Asserted with a real in-memory provider
// (the no-op default would carry no span context across the remote anchor).
func TestInvokeStampsRunTraceparent(t *testing.T) {
	ctx := context.Background()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(ctx)
		otel.SetTracerProvider(prev)
	})

	store := openSeeded(t, ctx)
	run := mustGetRun(t, ctx, store, "run-1")
	if len(run.TraceID) != 32 || len(run.RootSpanID) != 16 {
		t.Fatalf("seeded run anchor = (%q,%q), want 32/16 hex", run.TraceID, run.RootSpanID)
	}

	runner := &capturingRunner{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(), SampleRatio: 1,
	})
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	parts := strings.Split(runner.last.Traceparent, "-")
	if len(parts) != 4 || parts[1] != run.TraceID {
		t.Fatalf("wire traceparent = %q, want trace-id %s", runner.last.Traceparent, run.TraceID)
	}

	spans := exp.GetSpans()
	var invoke *tracetest.SpanStub
	for i := range spans {
		if spans[i].Name == "duraton.invoke" {
			invoke = &spans[i]
		}
	}
	if invoke == nil {
		t.Fatal("no duraton.invoke span exported")
	}
	if invoke.SpanContext.TraceID().String() != run.TraceID {
		t.Fatalf("invoke span trace id = %s, want %s (run anchor)", invoke.SpanContext.TraceID(), run.TraceID)
	}
	if invoke.Parent.SpanID().String() != run.RootSpanID {
		t.Fatalf("invoke span parent = %s, want anchor root %s", invoke.Parent.SpanID(), run.RootSpanID)
	}
	if !hasStringAttr(invoke.Attributes, "duraton.run.id", "run-1") {
		t.Fatalf("invoke span missing duraton.run.id=run-1 attribute: %v", invoke.Attributes)
	}
}

// TestInvokeCarriesRunSpend: the engine sums the run's journaled AI usage and hands
// it to the runner on the invoke ctx, so the runner can enforce a per-run cap against
// prior-pass spend (the step memo carries only outputs, not usage). A run with no
// model call carries no spend.
func TestInvokeCarriesRunSpend(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)

	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "classify", Index: 0, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	tokensIn, tokensOut, cost := int64(1200), int64(80), 0.0049
	if err := store.CompleteStep(ctx, domain.CompleteStepInput{
		RunID: "run-1", Name: "classify", Attempt: 1, Output: json.RawMessage(`"ok"`),
		Usage: &protocol.Usage{Model: "claude-opus-4-8", TokensIn: &tokensIn, TokensOut: &tokensOut, Cost: &cost},
	}); err != nil {
		t.Fatalf("complete step: %v", err)
	}

	runner := &capturingRunner{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: runner, Clock: fake.NewClock(time.Now()), Log: quietLog(),
	})
	if _, err := orch.RunOnce(ctx, "run-1"); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	sp := runner.last.Spent
	if sp == nil {
		t.Fatal("invoke ctx carried no spend for an AI run")
	}
	if sp.Tokens == nil || *sp.Tokens != tokensIn+tokensOut {
		t.Fatalf("spent tokens = %v, want %d", sp.Tokens, tokensIn+tokensOut)
	}
	if sp.Cost == nil || *sp.Cost != cost {
		t.Fatalf("spent cost = %v, want %v", sp.Cost, cost)
	}
}

func hasStringAttr(attrs []attribute.KeyValue, key, val string) bool {
	for _, a := range attrs {
		if string(a.Key) == key && a.Value.AsString() == val {
			return true
		}
	}
	return false
}
