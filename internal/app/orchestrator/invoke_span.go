package orchestrator

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/tracing"
	"github.com/anbturki/durarun/protocol"
)

// invokeWithSpan runs one runner invoke inside a "duraton.invoke" span nested under
// the run's durable trace anchor and linked to its triggering event. The span's
// context is what stamps the wire traceparent, so the runner's pass spans land in
// the same trace. A no-op tracer (tracing disabled) makes this free.
func (o *Orchestrator) invokeWithSpan(ctx context.Context, url string, run domain.Run, steps []domain.Step, failErr *protocol.StepError) (protocol.InvokeResult, error) {
	ctx, span := tracing.Tracer().Start(
		tracing.AnchorContext(ctx, run.TraceID, run.RootSpanID, o.deps.SampleRatio),
		"duraton.invoke",
		invokeSpanOptions(run)...,
	)
	defer span.End()

	result, err := o.deps.Runner.Invoke(ctx, run.NamespaceID, url, buildInvokeRequest(ctx, run, steps, failErr))
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
	}
	return result, err
}

func invokeSpanOptions(run domain.Run) []trace.SpanStartOption {
	attrs := []attribute.KeyValue{
		attribute.String("duraton.run.id", run.ID),
		attribute.String("duraton.workflow", run.WorkflowName),
		attribute.String("duraton.app", run.App),
		attribute.String("duraton.namespace.id", run.NamespaceID),
		attribute.Int("duraton.attempt", run.Attempt),
	}
	if run.Runner != "" {
		attrs = append(attrs, attribute.String("duraton.runner", run.Runner))
	}
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attrs...),
	}
	if link, ok := tracing.Link(run.LinkTraceparent); ok {
		opts = append(opts, trace.WithLinks(link))
	}
	return opts
}
