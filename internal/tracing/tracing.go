// Package tracing carries a run's OpenTelemetry trace across the queue and the
// engine<->runner boundary. It depends only on the otel API, so the use-case and
// adapter layers use it the way they use log/slog; the composition root wires the
// exporter. Every helper is a no-op until a provider is registered.
package tracing

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/anbturki/durarun"

// Tracer is the engine tracer (no-op until a provider is registered).
func Tracer() trace.Tracer { return otel.Tracer(tracerName) }

// NewTraceID and NewSpanID generate random hex ids for a run's durable trace
// anchor. Plain crypto/rand so the ingest path needs no otel provider.
func NewTraceID() string { return randomHex(16) }
func NewSpanID() string  { return randomHex(8) }

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Traceparent serializes ctx's active span to a W3C traceparent string, or "" when
// no span is recording. Stamps the per-pass span onto the invoke wire.
func Traceparent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.HasTraceID() || !sc.HasSpanID() {
		return ""
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-" + flags
}

// AnchorContext rebuilds a run's durable anchor (persisted trace_id + root_span_id)
// as a remote parent, so every per-pass invoke span across restarts and instances
// nests under the same virtual root. ratio reproduces the head sampler's decision
// from the stable trace id so the anchor's sampled flag is consistent everywhere.
func AnchorContext(ctx context.Context, traceID, rootSpanID string, ratio float64) context.Context {
	sc, ok := remoteSpanContext(traceID, rootSpanID, sampledByRatio(traceID, ratio))
	if !ok {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, sc)
}

// Link turns a stored traceparent (the run's triggering-event span) into a span
// Link. The async fan-out is correlated by link, not parent-child, per the OTel
// messaging convention. ok is false for an empty or malformed traceparent.
func Link(traceparent string) (trace.Link, bool) {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 {
		return trace.Link{}, false
	}
	sc, ok := remoteSpanContext(parts[1], parts[2], parts[3] == "01")
	if !ok {
		return trace.Link{}, false
	}
	return trace.Link{SpanContext: sc}, true
}

func remoteSpanContext(traceID, spanID string, sampled bool) (trace.SpanContext, bool) {
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		return trace.SpanContext{}, false
	}
	sid, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		return trace.SpanContext{}, false
	}
	var flags trace.TraceFlags
	if sampled {
		flags = trace.FlagsSampled
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: tid, SpanID: sid, TraceFlags: flags, Remote: true,
	}), true
}

// sampledByRatio mirrors sdktrace.TraceIDRatioBased's decision (bytes [8:16] of the
// trace id against a fraction-scaled bound) so the virtual anchor agrees with the
// head sampler without ever emitting a real root span.
func sampledByRatio(traceID string, ratio float64) bool {
	if ratio >= 1 {
		return true
	}
	if ratio <= 0 {
		return false
	}
	tid, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		return false
	}
	x := binary.BigEndian.Uint64(tid[8:16]) >> 1
	return x < uint64(ratio*(1<<63))
}
