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
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/metrics"
)

// TestShadowRunSuppressesTerminalWebhookAndFinishedEvent: a shadow (fork-compare) run
// reaching a terminal state must fire neither a terminal webhook nor a run.finished
// event - both are guarded on applyEmit/applyWebhook/applyRunWorkflow already, but the
// terminal seam (notifyRunTerminal, the run events) had no such guard, so a shadow
// run's completion looked identical to a real run's to every subscriber. A sibling
// non-shadow run in the same test proves the fix does not also suppress real runs.
func TestShadowRunSuppressesTerminalWebhookAndFinishedEvent(t *testing.T) {
	ctx := context.Background()
	store := openSeeded(t, ctx)
	createForkRun(t, ctx, store, "fork-1")
	finishedSubscriber(t, ctx, store)

	n := &captureNotifier{}
	dispatcher := &captureDispatcher{}
	orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Registry: store, Runner: newBatchRunner("done"),
		Clock: fake.NewClock(time.Now()), Dispatcher: dispatcher, Webhooks: n, Log: quietLog(),
	})

	if out := drive(t, ctx, orch, "fork-1"); out.Kind != orchestrator.Done {
		t.Fatalf("shadow run outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "fork-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("shadow run status = %s, want succeeded", run.Status)
	}
	if len(n.terminals) != 0 {
		t.Fatalf("shadow run terminal webhooks = %+v, want none", n.terminals)
	}
	if len(dispatcher.events) != 0 {
		t.Fatalf("shadow run emitted %d events, want 0 (no run.finished for a shadow run)", len(dispatcher.events))
	}

	if out := drive(t, ctx, orch, "run-1"); out.Kind != orchestrator.Done {
		t.Fatalf("normal run outcome = %v, want Done", out.Kind)
	}
	if run := mustGetRun(t, ctx, store, "run-1"); run.Status != domain.RunSucceeded {
		t.Fatalf("normal run status = %s, want succeeded", run.Status)
	}
	var sawSucceeded bool
	for _, tn := range n.terminals {
		if tn.kind == domain.EventRunSucceeded {
			sawSucceeded = true
		}
	}
	if !sawSucceeded {
		t.Fatalf("normal run terminals = %+v, want a run.succeeded notification", n.terminals)
	}
	if len(dispatcher.events) != 1 {
		t.Fatalf("normal run emitted %d events, want 1 (run.finished for a real run)", len(dispatcher.events))
	}
}

// TestShadowRunSpawnsNoOnFailureHandler: a shadow (fork-compare) run that fails a step on
// a workflow declaring onFailure must not spawn the handler run. The handler run carries no
// Fork, so it would be a real, non-shadow run - free to fire
// real terminal webhooks, a real run.finished event, real metrics and real child runs off a
// dry-run replay. Asserts the whole terminal seam stays silent and no extra run exists.
func TestShadowRunSpawnsNoOnFailureHandler(t *testing.T) {
	for _, tc := range []struct {
		name   string
		runID  string
		create func(*testing.T, context.Context, *sqlstore.Store, string)
	}{
		{"fork-compare", "fork-1", func(t *testing.T, ctx context.Context, s *sqlstore.Store, id string) {
			createForkRun(t, ctx, s, id)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := openSeeded(t, ctx)
			if err := store.RegisterWorkflow(ctx, domain.WorkflowDefinition{
				NamespaceID: domain.DefaultNamespaceID,
				Name:        "order.created", App: "order-app", Retry: domain.DefaultRetryPolicy(), OnFailure: true,
			}); err != nil {
				t.Fatalf("register: %v", err)
			}
			finishedSubscriber(t, ctx, store)
			tc.create(t, ctx, store, tc.runID)

			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			otel.SetMeterProvider(mp)
			t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
			rec, err := metrics.NewRecorder()
			if err != nil {
				t.Fatalf("new recorder: %v", err)
			}

			clk := fake.NewClock(time.Now())
			notifier := &captureNotifier{}
			dispatcher := &captureDispatcher{}
			runner := fake.NewRunner(
				[]fake.ScriptStep{{Name: "charge", FailFirst: 5}},
				"complete",
			).WithOnFailure([]fake.ScriptStep{{Name: "compensate", Data: "refunded"}}, "compensated")
			orch := orchestrator.New(orchestrator.Deps{Reserved: domain.NoReservedApps{},
				Store: store, Registry: store, Runner: runner, Clock: clk,
				Dispatcher: dispatcher, Webhooks: notifier, Metrics: rec, Log: quietLog(),
			})

			out := driveThroughBackoffs(t, ctx, orch, clk, tc.runID)
			if out.Kind != orchestrator.Done {
				t.Fatalf("shadow run outcome = %v, want Done", out.Kind)
			}
			if run := mustGetRun(t, ctx, store, tc.runID); run.Status != domain.RunFailed {
				t.Fatalf("shadow run status = %s, want failed", run.Status)
			}
			if len(out.EnqueueRunIDs) != 0 {
				t.Fatalf("shadow run enqueued %v, want nothing (no onFailure handler)", out.EnqueueRunIDs)
			}

			runs, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, Limit: 100})
			if err != nil {
				t.Fatalf("list runs: %v", err)
			}
			for _, r := range runs {
				if r.OnFailure {
					t.Fatalf("shadow run spawned onFailure run %q (shadowed=%v): a dry run must create no real run", r.ID, r.Shadowed())
				}
			}
			if n := runner.Executions("compensate"); n != 0 {
				t.Fatalf("onFailure handler executed %d times, want 0", n)
			}
			if len(notifier.terminals) != 0 {
				t.Fatalf("shadow run terminal webhooks = %+v, want none", notifier.terminals)
			}
			if len(dispatcher.events) != 0 {
				t.Fatalf("shadow run emitted %d events, want 0 (no run.finished)", len(dispatcher.events))
			}

			var rm metricdata.ResourceMetrics
			if err := reader.Collect(ctx, &rm); err != nil {
				t.Fatalf("collect: %v", err)
			}
			if n := counterSum(rm, "duraton.runs.finished"); n != 0 {
				t.Fatalf("runs.finished = %d, want 0 (no real terminal metric off a dry run)", n)
			}
		})
	}
}
