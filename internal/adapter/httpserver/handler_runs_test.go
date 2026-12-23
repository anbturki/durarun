package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

type fakeControl struct {
	err              error
	replayID         string
	replayInputIn    json.RawMessage
	forkSpecIn       domain.ForkSpec
	triggerOutcome   domain.TriggerOutcome
	triggerWorkflows []domain.TriggerWorkflowInput
	run              domain.Run
	workflows        []domain.WorkflowDefinition
	steps            []domain.Step
	logs             []domain.RunLogRecord
	logsOptsIn       domain.ListRunLogsOptions
	series           []domain.RunSeriesPoint
	sessions         []domain.SessionSummary
	sessionLimitIn   int
	runOptsIn        domain.ListRunsOptions
	runs             []domain.Run
	runListSnapshot  time.Time
	snapshotOptsIn   domain.ListRunsOptions
	snapshotCalled   bool
	debounce         []domain.DebounceBacklog
	batch            []domain.BatchBacklog
	concurrency      domain.NamespaceConcurrency
	flowNamespaceIn  string
	bulkResult       domain.BulkReplayResult
	bulkFilterIn     domain.BulkReplayFilter
	bulkCancelRes    domain.BulkCancelResult
	bulkCancelIn     domain.BulkCancelFilter
	ctrlActs         []domain.ControlAction
	ctrlActOptsIn    domain.ListControlActionsOptions
	event            domain.EventRecord

	approval        domain.Approval
	approvals       []domain.Approval
	approvalOptsIn  domain.ListApprovalsOptions
	decideIDIn      string
	decideVerdictIn domain.ApprovalVerdict
	decideByIn      string
	decideViaIn     domain.DecidedVia

	deliveries     []domain.WebhookDelivery
	deliveryOptsIn domain.ListWebhookDeliveriesOptions
	delivery       domain.WebhookDelivery
	attempts       []domain.WebhookDeliveryAttempt

	sourceDeliveries       []domain.WebhookSourceDelivery
	sourceDeliveryOptsIn   domain.ListWebhookSourceDeliveriesOptions
	sourceDelivery         domain.WebhookSourceDelivery
	sourceDeliveryAttempts []domain.WebhookSourceDeliveryAttempt

	endpoints     []domain.WebhookEndpoint
	sources       []domain.WebhookSource
	endpointStats []domain.WebhookEndpointStats
	statsSince    time.Time
}

func (f *fakeControl) Cancel(context.Context, string) error { return f.err }
func (f *fakeControl) Pause(context.Context, string) error  { return f.err }
func (f *fakeControl) Resume(context.Context, string) error { return f.err }
func (f *fakeControl) ReplayRun(_ context.Context, in domain.ReplayRequest) (domain.ReplayOutcome, error) {
	f.replayInputIn = in.Input
	return domain.ReplayOutcome{RunID: f.replayID}, f.err
}
func (f *fakeControl) ForkCompare(_ context.Context, _ string, spec domain.ForkSpec) (string, error) {
	f.forkSpecIn = spec
	return f.replayID, f.err
}
func (f *fakeControl) BulkReplay(_ context.Context, filter domain.BulkReplayFilter) (domain.BulkReplayResult, error) {
	f.bulkFilterIn = filter
	return f.bulkResult, f.err
}
func (f *fakeControl) BulkCancel(_ context.Context, filter domain.BulkCancelFilter) (domain.BulkCancelResult, error) {
	f.bulkCancelIn = filter
	return f.bulkCancelRes, f.err
}
func (f *fakeControl) TriggerWorkflow(_ context.Context, in domain.TriggerWorkflowInput) (domain.TriggerOutcome, error) {
	f.triggerWorkflows = append(f.triggerWorkflows, in)
	return f.triggerOutcome, f.err
}
func (f *fakeControl) GetRun(context.Context, string) (domain.Run, error) { return f.run, nil }
func (f *fakeControl) GetApproval(context.Context, string) (domain.Approval, error) {
	return f.approval, f.err
}
func (f *fakeControl) ListApprovals(_ context.Context, opts domain.ListApprovalsOptions) ([]domain.Approval, error) {
	f.approvalOptsIn = opts
	return f.approvals, f.err
}
func (f *fakeControl) DecideApproval(ctx context.Context, id string, verdict domain.ApprovalVerdict) (domain.Approval, error) {
	// Resolve first, exactly as the real controller does, so a handler test still sees
	// a malformed verdict refused. It calls the domain rule rather than restating it.
	if _, _, err := verdict.Resolve(); err != nil {
		return domain.Approval{}, err
	}
	f.decideIDIn, f.decideVerdictIn = id, verdict
	f.decideByIn = domain.ActorFromContext(ctx)
	f.decideViaIn = domain.DecisionSurfaceFromContext(ctx)
	return f.approval, f.err
}
func (f *fakeControl) PurgeNamespaceData(context.Context, time.Time, map[string]string) (domain.NamespacePurgeCounts, error) {
	return domain.NamespacePurgeCounts{}, f.err
}
func (f *fakeControl) EraseNamespaceData(context.Context) (domain.NamespaceEraseCounts, error) {
	return domain.NamespaceEraseCounts{}, f.err
}
func (f *fakeControl) ListRuns(_ context.Context, opts domain.ListRunsOptions) ([]domain.Run, error) {
	f.runOptsIn = opts
	return f.runs, nil
}
func (f *fakeControl) RunListSnapshot(_ context.Context, opts domain.ListRunsOptions) (time.Time, error) {
	f.snapshotCalled = true
	f.snapshotOptsIn = opts
	return f.runListSnapshot, f.err
}
func (f *fakeControl) RunStatusCounts(_ context.Context, opts domain.ListRunsOptions) (map[domain.RunStatus]int, error) {
	f.runOptsIn = opts
	return nil, nil
}
func (f *fakeControl) RunTimeSeries(_ context.Context, opts domain.ListRunsOptions, _ int) ([]domain.RunSeriesPoint, error) {
	f.runOptsIn = opts
	return f.series, f.err
}
func (f *fakeControl) ListSessions(_ context.Context, opts domain.ListRunsOptions, limit int) ([]domain.SessionSummary, error) {
	f.runOptsIn = opts
	f.sessionLimitIn = limit
	return f.sessions, f.err
}
func (f *fakeControl) ListSteps(context.Context, string) ([]domain.Step, error) {
	return f.steps, f.err
}
func (f *fakeControl) ListRunLogs(_ context.Context, opts domain.ListRunLogsOptions) ([]domain.RunLogRecord, error) {
	f.logsOptsIn = opts
	return f.logs, f.err
}
func (f *fakeControl) ListRunLogsNewestFirst(context.Context, domain.ListRunLogsBeforeOptions) ([]domain.RunLogRecord, error) {
	return f.logs, f.err
}
func (f *fakeControl) ListRunTransitionsNewestFirst(context.Context, domain.ListRunTransitionsBeforeOptions) ([]domain.TimelineFrame, error) {
	return nil, f.err
}
func (f *fakeControl) ListRunTimeline(context.Context, domain.ListRunTimelineOptions) ([]domain.TimelineFrame, error) {
	return nil, f.err
}
func (f *fakeControl) ListNamespaceTimeline(context.Context, domain.ListNamespaceTimelineOptions) ([]domain.NamespaceTimelineFrame, error) {
	return nil, f.err
}
func (f *fakeControl) ListWorkflows(context.Context, string) ([]domain.WorkflowDefinition, error) {
	return f.workflows, f.err
}
func (f *fakeControl) ListApps(context.Context, string) ([]domain.App, error) {
	return nil, nil
}
func (f *fakeControl) ListRunners(context.Context, string, string) ([]domain.RunnerEndpoint, error) {
	return nil, f.err
}
func (f *fakeControl) DebounceBacklogs(_ context.Context, namespaceID string) ([]domain.DebounceBacklog, error) {
	f.flowNamespaceIn = namespaceID
	return f.debounce, f.err
}
func (f *fakeControl) BatchBacklogs(_ context.Context, namespaceID string) ([]domain.BatchBacklog, error) {
	f.flowNamespaceIn = namespaceID
	return f.batch, f.err
}
func (f *fakeControl) NamespaceConcurrency(_ context.Context, namespaceID string) (domain.NamespaceConcurrency, error) {
	f.flowNamespaceIn = namespaceID
	return f.concurrency, f.err
}
func (f *fakeControl) ListEvents(context.Context, domain.ListEventsOptions) ([]domain.EventRecord, error) {
	return nil, nil
}
func (f *fakeControl) GetEvent(context.Context, string) (domain.EventRecord, error) {
	return f.event, f.err
}
func (f *fakeControl) ListControlActions(_ context.Context, opts domain.ListControlActionsOptions) ([]domain.ControlAction, error) {
	f.ctrlActOptsIn = opts
	return f.ctrlActs, f.err
}
func (f *fakeControl) ListWebhookDeliveries(_ context.Context, opts domain.ListWebhookDeliveriesOptions) ([]domain.WebhookDelivery, error) {
	f.deliveryOptsIn = opts
	return f.deliveries, f.err
}
func (f *fakeControl) GetWebhookDelivery(context.Context, string) (domain.WebhookDelivery, []domain.WebhookDeliveryAttempt, error) {
	return f.delivery, f.attempts, f.err
}
func (f *fakeControl) ListWebhookSourceDeliveries(_ context.Context, opts domain.ListWebhookSourceDeliveriesOptions) ([]domain.WebhookSourceDelivery, error) {
	f.sourceDeliveryOptsIn = opts
	return f.sourceDeliveries, f.err
}
func (f *fakeControl) GetWebhookSourceDelivery(context.Context, string) (domain.WebhookSourceDelivery, []domain.WebhookSourceDeliveryAttempt, error) {
	return f.sourceDelivery, f.sourceDeliveryAttempts, f.err
}
func (f *fakeControl) ListWebhookEndpoints(context.Context, string) ([]domain.WebhookEndpoint, error) {
	return f.endpoints, f.err
}
func (f *fakeControl) GetWebhookEndpoint(context.Context, string) (domain.WebhookEndpoint, error) {
	if len(f.endpoints) == 0 {
		return domain.WebhookEndpoint{}, domain.ErrWebhookEndpointNotFound
	}
	return f.endpoints[0], f.err
}
func (f *fakeControl) ListWebhookSources(context.Context, string) ([]domain.WebhookSource, error) {
	return f.sources, f.err
}
func (f *fakeControl) GetWebhookSource(context.Context, string) (domain.WebhookSource, error) {
	if len(f.sources) == 0 {
		return domain.WebhookSource{}, domain.ErrWebhookSourceNotFound
	}
	return f.sources[0], f.err
}
func (f *fakeControl) WebhookEndpointStats(_ context.Context, _ string, since time.Time) ([]domain.WebhookEndpointStats, error) {
	f.statsSince = since
	return f.endpointStats, f.err
}

func TestRunReadHandlersThreadWorkflowFilter(t *testing.T) {
	for _, path := range []string{
		"/runs?workflow=send",
	} {
		t.Run(path, func(t *testing.T) {
			f := &fakeControl{}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if f.runOptsIn.WorkflowName != "send" {
				t.Fatalf("WorkflowName not threaded into opts: %+v", f.runOptsIn)
			}
		})
	}
}

func TestRunReadHandlersThreadReplayOfFilter(t *testing.T) {
	for _, path := range []string{
		"/runs?replayOf=run_src",
	} {
		t.Run(path, func(t *testing.T) {
			f := &fakeControl{}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if f.runOptsIn.ReplayOf != "run_src" {
				t.Fatalf("ReplayOf not threaded into opts: %+v", f.runOptsIn)
			}
		})
	}
}

func TestRunReadHandlersThreadParentRunIDFilter(t *testing.T) {
	for _, path := range []string{
		"/runs?parentRunId=run_parent",
	} {
		t.Run(path, func(t *testing.T) {
			f := &fakeControl{}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}
			if f.runOptsIn.ParentRunID != "run_parent" {
				t.Fatalf("ParentRunID not threaded into opts: %+v", f.runOptsIn)
			}
		})
	}
}

func TestListRunsThreadsDeepSearchFlag(t *testing.T) {
	cases := []struct {
		path        string
		wantSearch  string
		wantPayload bool
	}{
		{"/runs?q=abc&deep=1", "abc", true},
		{"/runs?q=abc", "abc", false},
		{"/runs?deep=1", "", true},
	}
	for _, c := range cases {
		t.Run(c.path, func(t *testing.T) {
			f := &fakeControl{}
			req := httptest.NewRequest(http.MethodGet, c.path, nil)
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

			if f.runOptsIn.Search != c.wantSearch {
				t.Fatalf("Search = %q, want %q", f.runOptsIn.Search, c.wantSearch)
			}
			if f.runOptsIn.SearchPayload != c.wantPayload {
				t.Fatalf("SearchPayload = %v, want %v", f.runOptsIn.SearchPayload, c.wantPayload)
			}
		})
	}
}

func TestListRunsFirstPageUsesDatabaseSnapshot(t *testing.T) {
	dbSnap := time.Unix(1_700_000_000, 0).UTC()
	f := &fakeControl{runListSnapshot: dbSnap}
	req := httptest.NewRequest(http.MethodGet, "/runs?status=all", nil)
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body)
	}
	if !f.snapshotCalled {
		t.Fatal("first page must capture the freeze bound from the database")
	}
	if !f.runOptsIn.Snapshot.Equal(dbSnap) {
		t.Fatalf("list Snapshot = %s, want the DB-read bound %s", f.runOptsIn.Snapshot, dbSnap)
	}
	if !f.snapshotOptsIn.Snapshot.IsZero() {
		t.Fatalf("RunListSnapshot must be asked without a self-limiting bound: %s", f.snapshotOptsIn.Snapshot)
	}
	if f.runOptsIn.Status != domain.RunStatusAllFilter {
		t.Fatalf(`Status = %q, want "all" threaded verbatim`, f.runOptsIn.Status)
	}
}

func TestListRunsWithCursorKeepsFrozenSnapshot(t *testing.T) {
	frozen := time.Unix(1_600_000_000, 0).UTC()
	last := domain.Run{ID: "r9", StartedAt: time.Unix(1_600_000_100, 0).UTC()}
	cursor := encodeRunCursor(domain.RunSortStarted, true, frozen, last)

	f := &fakeControl{runListSnapshot: time.Unix(1_700_000_000, 0).UTC()}
	req := httptest.NewRequest(http.MethodGet, "/runs?cursor="+cursor, nil)
	rec := httptest.NewRecorder()
	testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body)
	}
	if f.snapshotCalled {
		t.Fatal("a cursor-bearing page must reuse the cursor's frozen bound, not recompute it")
	}
	if !f.runOptsIn.Snapshot.Equal(frozen) {
		t.Fatalf("list Snapshot = %s, want the cursor's frozen bound %s", f.runOptsIn.Snapshot, frozen)
	}
}

func retryStatus(t *testing.T, body string, f *fakeControl) int {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}
	req := httptest.NewRequest(http.MethodPost, "/runs/run-1/replay", strings.NewReader(body))
	rec := httptest.NewRecorder()
	testRoutes(d).ServeHTTP(rec, req)
	return rec.Code
}

func TestRetryFromStepHandler(t *testing.T) {
	cases := []struct {
		name string
		body string
		err  error
		want int
	}{
		{"ok", `{"fromStep":"c"}`, nil, http.StatusCreated},
		{"fromStep with input", `{"fromStep":"c","input":{}}`, nil, http.StatusUnprocessableEntity},
		{"invalid body", `not json`, nil, http.StatusBadRequest},
		{"unknown step", `{"fromStep":"c"}`, domain.ErrStepNotFound, http.StatusNotFound},
		{"not terminal", `{"fromStep":"c"}`, domain.ErrRunNotTerminal, http.StatusConflict},
		{"suspended namespace", `{"fromStep":"c"}`, domain.ErrNamespaceSuspended, http.StatusConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeControl{
				err:      tc.err,
				replayID: "run-2",
				run:      domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunFailed},
			}
			if got := retryStatus(t, tc.body, f); got != tc.want {
				t.Fatalf("status = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestReplayHandlerInputOverride(t *testing.T) {
	newRun := domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunFailed}

	t.Run("no body replays verbatim (nil override)", func(t *testing.T) {
		f := &fakeControl{replayID: "run-2", run: newRun}
		req := httptest.NewRequest(http.MethodPost, "/runs/run-1/replay", nil)
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201", rec.Code)
		}
		if f.replayInputIn != nil {
			t.Fatalf("override = %s, want nil", f.replayInputIn)
		}
	})

	t.Run("input body threads the override", func(t *testing.T) {
		f := &fakeControl{replayID: "run-2", run: newRun}
		req := httptest.NewRequest(http.MethodPost, "/runs/run-1/replay", strings.NewReader(`{"input":{"orderId":"X"}}`))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201", rec.Code)
		}
		if got := string(f.replayInputIn); got != `{"orderId":"X"}` {
			t.Fatalf("override = %s, want {\"orderId\":\"X\"}", got)
		}
	})

	t.Run("malformed body is 400", func(t *testing.T) {
		f := &fakeControl{replayID: "run-2", run: newRun}
		req := httptest.NewRequest(http.MethodPost, "/runs/run-1/replay", strings.NewReader("not json"))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})
}

func TestBulkReplayHandler(t *testing.T) {
	t.Run("threads filter and returns the result", func(t *testing.T) {
		f := &fakeControl{bulkResult: domain.BulkReplayResult{Matched: 5, Replayed: 4, Skipped: 1, Capped: true}}
		body := `{"status":"failed","app":"shop","since":"2026-06-01T00:00:00Z"}`
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_replay", strings.NewReader(body))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if f.bulkFilterIn.Status != domain.RunFailed || f.bulkFilterIn.App != "shop" || f.bulkFilterIn.Since.IsZero() {
			t.Fatalf("filter not threaded: %+v", f.bulkFilterIn)
		}
		if b := rec.Body.String(); !strings.Contains(b, `"replayed":4`) || !strings.Contains(b, `"capped":true`) {
			t.Fatalf("body = %s", b)
		}
	})

	t.Run("invalid body is 400", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_replay", strings.NewReader("not json"))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("empty filter is 400 (no namespace-wide replay)", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_replay", strings.NewReader("{}"))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("suspended namespace is 409", func(t *testing.T) {
		f := &fakeControl{err: domain.ErrNamespaceSuspended}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_replay", strings.NewReader(`{"status":"failed"}`))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409", rec.Code)
		}
	})
}

func TestBulkCancelHandler(t *testing.T) {
	t.Run("threads filter (incl. tags) and returns the result", func(t *testing.T) {
		f := &fakeControl{bulkCancelRes: domain.BulkCancelResult{Matched: 3, Cancelled: 2, Skipped: 1, Capped: true}}
		body := `{"status":"queued","app":"shop","tags":{"customerId":"A"}}`
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", strings.NewReader(body))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if f.bulkCancelIn.Status != domain.RunQueued || f.bulkCancelIn.App != "shop" || f.bulkCancelIn.Tags["customerId"] != "A" {
			t.Fatalf("filter not threaded: %+v", f.bulkCancelIn)
		}
		if b := rec.Body.String(); !strings.Contains(b, `"cancelled":2`) || !strings.Contains(b, `"capped":true`) {
			t.Fatalf("body = %s", b)
		}
	})

	t.Run("empty filter is 400 (no namespace-wide cancel)", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", strings.NewReader("{}"))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("a tag-only filter is scoped enough (200)", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", strings.NewReader(`{"tags":{"region":"eu"}}`))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (tags scope the call)", rec.Code)
		}
	})

	t.Run("an over-limit tag is 400", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", strings.NewReader(`{"tags":{"":"x"}}`))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 for an invalid tag", rec.Code)
		}
	})

	t.Run("threads the reason", func(t *testing.T) {
		f := &fakeControl{}
		req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", strings.NewReader(`{"status":"queued","reason":"project_deleted"}`))
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || f.bulkCancelIn.Reason != "project_deleted" {
			t.Fatalf("status = %d, reason = %q, want 200 and project_deleted", rec.Code, f.bulkCancelIn.Reason)
		}
	})

	t.Run("a reason past the bound is 400", func(t *testing.T) {
		for _, reason := range []string{strings.Repeat("é", domain.MaxReasonLength+1), "a\x00b"} {
			f := &fakeControl{}
			body, _ := json.Marshal(map[string]string{"status": "queued", "reason": reason})
			req := httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", bytes.NewReader(body))
			rec := httptest.NewRecorder()
			testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest || f.bulkCancelIn.NamespaceID != "" {
				t.Fatalf("reason of %d bytes: status = %d, want 400 and no cancel", len(reason), rec.Code)
			}
		}
		f := &fakeControl{}
		body, _ := json.Marshal(map[string]string{"status": "queued", "reason": strings.Repeat("é", domain.MaxReasonLength)})
		rec := httptest.NewRecorder()
		testRoutes(Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/runs/bulk_cancel", bytes.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("a reason of exactly %d characters = %d, want 200", domain.MaxReasonLength, rec.Code)
		}
	})
}

func actionStatus(t *testing.T, action string, f *fakeControl) int {
	t.Helper()
	d := Deps{Reserved: domain.NoReservedApps{}, RunnerKinds: servedRunners{}, Controller: f, Reader: f}
	req := httptest.NewRequest(http.MethodPost, "/runs/run-1/"+action, nil)
	rec := httptest.NewRecorder()
	testRoutes(d).ServeHTTP(rec, req)
	return rec.Code
}

func TestRunControlHandlers(t *testing.T) {
	cases := []struct {
		name   string
		action string
		err    error
		want   int
	}{
		{"cancel ok", "cancel", nil, http.StatusOK},
		{"cancel unknown", "cancel", domain.ErrRunNotFound, http.StatusNotFound},
		{"cancel terminal", "cancel", domain.ErrRunTerminal, http.StatusConflict},
		{"replay ok", "replay", nil, http.StatusCreated},
		{"replay not terminal", "replay", domain.ErrRunNotTerminal, http.StatusConflict},
		{"replay unknown", "replay", domain.ErrRunNotFound, http.StatusNotFound},
		{"replay suspended namespace", "replay", domain.ErrNamespaceSuspended, http.StatusConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeControl{
				err:      tc.err,
				replayID: "run-2",
				run:      domain.Run{ID: "run-1", NamespaceID: domain.DefaultNamespaceID, Status: domain.RunQueued},
			}
			if got := actionStatus(t, tc.action, f); got != tc.want {
				t.Fatalf("status = %d, want %d", got, tc.want)
			}
		})
	}
}

// servedRunners reaches every runner over HTTP.
type servedRunners struct{}

func (servedRunners) KindOf(string) domain.RunnerTransportKind {
	return domain.RunnerTransportKindServe
}
