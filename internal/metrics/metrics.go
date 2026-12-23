// Package metrics records engine run/step/queue measurements through the
// OpenTelemetry metric API. Like internal/tracing it is API-only: every
// instrument is a no-op until the composition root registers a MeterProvider.
package metrics

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const meterName = "github.com/anbturki/durarun"

// Metric label keys.
const (
	attrWorkflow = "duraton.workflow"
	attrApp      = "duraton.app"
	attrStatus   = "duraton.status"
	attrOutcome  = "duraton.outcome"
)

// Meter is the engine meter (no-op until a provider is registered).
func Meter() metric.Meter { return otel.Meter(meterName) }

// Recorder holds the engine's instruments. Construct it after the composition
// root has (or has not) registered a provider; a nil-provider Recorder records
// into no-op instruments.
type Recorder struct {
	meter         metric.Meter
	runsStarted   metric.Int64Counter
	runsFinished  metric.Int64Counter
	runRetries    metric.Int64Counter
	runDuration   metric.Int64Histogram
	stepsFinished metric.Int64Counter
	stepDuration  metric.Float64Histogram
	queueWait     metric.Float64Histogram
	events        metric.Int64Counter
	triggers      metric.Int64Counter
}

// runDurationBucketsMs spans queue wait through long durable sleeps: a run's
// duration is its whole end-to-end lifetime, so the default sub-10s histogram
// boundaries would collapse most runs into the overflow bucket.
var runDurationBucketsMs = []float64{5, 25, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000, 300_000, 600_000, 1_800_000, 3_600_000}

// latencyBucketsS are step-scale second boundaries for the step-duration and
// queue-wait histograms: a single step (or a queue wait) is far shorter than a
// whole run, so reusing the run-duration boundaries (up to 1h) would collapse
// almost everything into the first bucket. Seconds per the OTel duration
// convention (durations SHOULD be measured in `s`).
var latencyBucketsS = []float64{0.005, 0.025, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300}

// NewRecorder builds the instruments off the global meter. The returned Recorder
// is always usable; err only carries instrument-registration failures.
func NewRecorder() (*Recorder, error) {
	b := builder{m: Meter()}
	r := &Recorder{
		meter:         b.m,
		runsStarted:   b.counter("duraton.runs.started", "Runs that entered the running state", "{run}"),
		runsFinished:  b.counter("duraton.runs.finished", "Runs that reached a terminal state", "{run}"),
		runRetries:    b.counter("duraton.runs.retries", "Run attempts re-scheduled after a transient failure", "{retry}"),
		runDuration:   b.histogram("duraton.run.duration", "End-to-end duration of a terminal run", "ms", runDurationBucketsMs),
		stepsFinished: b.counter("duraton.steps.finished", "Step bodies that settled, by terminal status", "{step}"),
		stepDuration:  b.histogramF("duraton.step.duration", "Per-attempt duration of a settled step", "s", latencyBucketsS),
		queueWait:     b.histogramF("duraton.run.queue.wait", "Time a run waited in the queue before its first dispatch", "s", latencyBucketsS),
		events:        b.counter("duraton.events.received", "Events accepted at ingest", "{event}"),
		triggers:      b.counter("duraton.trigger.outcomes", "Per-workflow trigger outcomes (triggered/deduped/debounced/batched/dropped)", "{trigger}"),
	}
	return r, b.err
}

type builder struct {
	m   metric.Meter
	err error
}

func (b *builder) counter(name, desc, unit string) metric.Int64Counter {
	c, err := b.m.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
	b.err = errors.Join(b.err, err)
	return c
}

func (b *builder) histogram(name, desc, unit string, buckets []float64) metric.Int64Histogram {
	h, err := b.m.Int64Histogram(name,
		metric.WithDescription(desc), metric.WithUnit(unit),
		metric.WithExplicitBucketBoundaries(buckets...))
	b.err = errors.Join(b.err, err)
	return h
}

func (b *builder) histogramF(name, desc, unit string, buckets []float64) metric.Float64Histogram {
	h, err := b.m.Float64Histogram(name,
		metric.WithDescription(desc), metric.WithUnit(unit),
		metric.WithExplicitBucketBoundaries(buckets...))
	b.err = errors.Join(b.err, err)
	return h
}

func (r *Recorder) RunStarted(ctx context.Context, workflow, app string) {
	if r == nil {
		return
	}
	r.runsStarted.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app)))
}

func (r *Recorder) RunFinished(ctx context.Context, workflow, app, status string, durMs int64) {
	if r == nil {
		return
	}
	set := metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app),
		attribute.String(attrStatus, status))
	r.runsFinished.Add(ctx, 1, set)
	r.runDuration.Record(ctx, durMs, set)
}

func (r *Recorder) RunRetried(ctx context.Context, workflow, app string) {
	if r == nil {
		return
	}
	r.runRetries.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app)))
}

// StepFinished counts a settled step body and records its engine-side duration
// (durMs, converted to seconds). The duration is the span the engine persists as
// Step.DurationMs - a synchronous step that the runner already executed settles in
// near-zero engine time.
func (r *Recorder) StepFinished(ctx context.Context, workflow, app, status string, durMs int64) {
	if r == nil {
		return
	}
	set := metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app),
		attribute.String(attrStatus, status))
	r.stepsFinished.Add(ctx, 1, set)
	r.stepDuration.Record(ctx, float64(durMs)/1000, set)
}

// QueueWait records how long a run waited between enqueue and its first dispatch
// out of the queue (waitMs, converted to seconds).
func (r *Recorder) QueueWait(ctx context.Context, workflow, app string, waitMs int64) {
	if r == nil {
		return
	}
	r.queueWait.Record(ctx, float64(waitMs)/1000, metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app)))
}

func (r *Recorder) EventReceived(ctx context.Context) {
	if r == nil {
		return
	}
	r.events.Add(ctx, 1)
}

func (r *Recorder) TriggerOutcome(ctx context.Context, workflow, app, outcome string) {
	if r == nil {
		return
	}
	r.triggers.Add(ctx, 1, metric.WithAttributes(
		attribute.String(attrWorkflow, workflow), attribute.String(attrApp, app),
		attribute.String(attrOutcome, outcome)))
}

// ObserveQueueDepth registers an async gauge that reads the live queue length on
// each collection. depth runs on the collection goroutine, so it must not block.
func (r *Recorder) ObserveQueueDepth(depth func(context.Context) int64) error {
	if r == nil {
		return nil
	}
	gauge, err := r.meter.Int64ObservableGauge("duraton.queue.depth",
		metric.WithDescription("Items currently waiting in the run queue"), metric.WithUnit("{item}"))
	if err != nil {
		return err
	}
	_, err = r.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		o.ObserveInt64(gauge, depth(ctx))
		return nil
	}, gauge)
	return err
}
