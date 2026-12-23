package orchestrator_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/metrics"
)

// TestRunAndStepMetricsEmittedOnSuccess drives a real run with two step bodies to
// success through the orchestrator and asserts the run/step instruments fired at
// their seams - the wiring units can't see because the Recorder is injected.
func TestRunAndStepMetricsEmittedOnSuccess(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	rec, err := metrics.NewRecorder()
	if err != nil {
		t.Fatalf("new recorder: %v", err)
	}

	ctx := context.Background()
	store := openSeeded(t, ctx)
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Clock: fake.NewClock(time.Now()),
		Dispatcher: &captureDispatcher{}, Log: quietLog(), Metrics: rec,
		Runner: fake.NewRunner([]fake.ScriptStep{
			{Name: "charge", Data: "ok"},
			{Name: "ship", Data: "ok"},
		}, "complete"),
	})
	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("outcome = %v, want Done", out.Kind)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	if n := counterSum(rm, "duraton.runs.started"); n != 1 {
		t.Errorf("runs.started = %d, want 1", n)
	}
	if n := counterSum(rm, "duraton.runs.finished"); n != 1 {
		t.Errorf("runs.finished = %d, want 1", n)
	}
	if n := counterSum(rm, "duraton.steps.finished"); n != 2 {
		t.Errorf("steps.finished = %d, want 2 (charge + ship)", n)
	}
	if n := histogramCount(rm, "duraton.run.duration"); n != 1 {
		t.Errorf("run.duration recorded %d times, want 1", n)
	}
}

func counterSum(rm metricdata.ResourceMetrics, name string) int64 {
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range sum.DataPoints {
					total += dp.Value
				}
			}
		}
	}
	return total
}

func histogramCount(rm metricdata.ResourceMetrics, name string) uint64 {
	var total uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			if h, ok := m.Data.(metricdata.Histogram[int64]); ok {
				for _, dp := range h.DataPoints {
					total += dp.Count
				}
			}
		}
	}
	return total
}
