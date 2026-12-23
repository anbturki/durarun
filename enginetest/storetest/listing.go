package storetest

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// listingFixture is four runs in nsA, one second apart, plus one in nsB:
//
//	alpha-one   alpha/web  queued     session s1, event evt-1, tag tier=gold, 15 tokens, cost 0.5
//	beta-two    beta/api   running    session s1, cron, tags tier=gold region=eu, cost 0.25
//	gamma-three alpha/web  succeeded  5s, replay and child of alpha-one
//	delta-four  beta/web   failed     2s, error "Card declined"
func listingFixture(t *testing.T, newStore NewStore) *harness {
	h := open(t, newStore)
	h.createRun(domain.CreateRunInput{ID: "alpha-one", WorkflowName: "alpha", App: "web", Session: "s1", SourceEventID: "evt-1",
		Input: json.RawMessage(`{"customer":{"name":"alice"}}`), Tags: map[string]string{"tier": "gold"}})
	h.advance(tick)
	h.createRun(domain.CreateRunInput{ID: "beta-two", WorkflowName: "beta", App: "api", Session: "s1", TriggerKind: domain.TriggerCron,
		Tags: map[string]string{"tier": "gold", "region": "eu"}})
	h.advance(tick)
	h.createRun(domain.CreateRunInput{ID: "gamma-three", WorkflowName: "alpha", App: "web", ReplayOf: "alpha-one", ParentRunID: "alpha-one"})
	h.advance(tick)
	h.createRun(domain.CreateRunInput{ID: "delta-four", WorkflowName: "beta", App: "web"})
	h.createRun(domain.CreateRunInput{ID: "foreign", NamespaceID: nsB})

	expectNoErr(t, "running", h.store.UpdateRunStatus(h.ctx, "beta-two", domain.RunRunning))
	h.completeStepWithUsage("alpha-one", "plan", 0, &protocol.Usage{TokensIn: ptr(int64(10)), TokensOut: ptr(int64(5)), Cost: ptr(0.5)})
	h.completeStepWithUsage("beta-two", "price", 0, &protocol.Usage{Cost: ptr(0.25)})
	h.advance(2 * tick)
	if _, err := h.store.FailRunCascade(h.ctx, "delta-four", protocol.StepError{Message: "Card declined"}); err != nil {
		t.Fatal(err)
	}
	h.advance(2 * tick)
	if _, err := h.store.CompleteRun(h.ctx, "gamma-three", json.RawMessage(`{"shipped":true}`)); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) listRunIDs(opts domain.ListRunsOptions) []string {
	h.t.Helper()
	if opts.NamespaceID == "" {
		opts.NamespaceID = nsA
	}
	runs, err := h.store.ListRuns(h.ctx, opts)
	expectNoErr(h.t, "list runs", err)
	return runIDs(runs)
}

func runListingCases(t *testing.T, newStore NewStore) {
	t.Run("list runs filters by every axis", func(t *testing.T) {
		h := listingFixture(t, newStore)
		all := []string{"alpha-one", "beta-two", "gamma-three", "delta-four"}
		for _, c := range []struct {
			name string
			opts domain.ListRunsOptions
			want []string
		}{
			{"everything, oldest first", domain.ListRunsOptions{}, all},
			{"newest first", domain.ListRunsOptions{Desc: true}, []string{"delta-four", "gamma-three", "beta-two", "alpha-one"}},
			{"other namespace", domain.ListRunsOptions{NamespaceID: nsB}, []string{"foreign"}},
			{"app", domain.ListRunsOptions{App: "web"}, []string{"alpha-one", "gamma-three", "delta-four"}},
			{"workflow", domain.ListRunsOptions{WorkflowName: "alpha"}, []string{"alpha-one", "gamma-three"}},
			{"exact status", domain.ListRunsOptions{Status: domain.RunRunning}, []string{"beta-two"}},
			{"active alias", domain.ListRunsOptions{Status: domain.RunStatusActiveFilter}, []string{"alpha-one", "beta-two"}},
			{"all alias", domain.ListRunsOptions{Status: domain.RunStatusAllFilter}, all},
			{"trigger kind", domain.ListRunsOptions{TriggerKind: domain.TriggerCron}, []string{"beta-two"}},
			{"event", domain.ListRunsOptions{EventID: "evt-1"}, []string{"alpha-one"}},
			{"session", domain.ListRunsOptions{Session: "s1"}, []string{"alpha-one", "beta-two"}},
			{"replay of", domain.ListRunsOptions{ReplayOf: "alpha-one"}, []string{"gamma-three"}},
			{"children", domain.ListRunsOptions{ParentRunID: "alpha-one"}, []string{"gamma-three"}},
			{"one tag", domain.ListRunsOptions{Tags: map[string]string{"tier": "gold"}}, []string{"alpha-one", "beta-two"}},
			{"every tag", domain.ListRunsOptions{Tags: map[string]string{"tier": "gold", "region": "eu"}}, []string{"beta-two"}},
			{"since", domain.ListRunsOptions{Since: epoch.Add(2 * tick)}, []string{"gamma-three", "delta-four"}},
			{"snapshot", domain.ListRunsOptions{Snapshot: epoch.Add(tick)}, []string{"alpha-one", "beta-two"}},
			{"limit", domain.ListRunsOptions{Limit: 2}, []string{"alpha-one", "beta-two"}},
			{"search by id", domain.ListRunsOptions{Search: "two"}, []string{"beta-two"}},
			{"search by workflow", domain.ListRunsOptions{Search: "beta"}, []string{"beta-two", "delta-four"}},
			{"search is case sensitive on ids", domain.ListRunsOptions{Search: "Two"}, nil},
			{"search treats _ as one character", domain.ListRunsOptions{Search: "_one"}, []string{"alpha-one"}},
			{"search skips payloads by default", domain.ListRunsOptions{Search: "alice"}, nil},
			{"search a payload value", domain.ListRunsOptions{Search: "alice", SearchPayload: true}, []string{"alpha-one"}},
			{"search a payload as stored text", domain.ListRunsOptions{Search: `"name": "alice"`, SearchPayload: true}, []string{"alpha-one"}},
			{"search a result", domain.ListRunsOptions{Search: "shipped", SearchPayload: true}, []string{"gamma-three"}},
			{"search an error ignoring case", domain.ListRunsOptions{Search: "DECLINED", SearchPayload: true}, []string{"delta-four"}},
		} {
			if got := h.listRunIDs(c.opts); !slices.Equal(got, c.want) {
				t.Errorf("%s: runs = %v, want %v", c.name, got, c.want)
			}
		}
		runs, _ := h.store.ListRuns(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, Session: "s1"})
		if runs[1].Tags["region"] != "eu" || runs[0].AITokens == nil || *runs[0].AITokens != 15 || runs[0].StepCount != 1 {
			t.Fatalf("listed runs lack tags or rollups: %+v", runs)
		}
	})

	t.Run("payload search matches the stored text form", func(t *testing.T) {
		h := open(t, newStore)
		h.createRun(domain.CreateRunInput{ID: "run-a", Input: json.RawMessage(`{"abc":[1e2,2.50],"zz":1,"abc":"last"}`)})
		for search, want := range map[string]bool{
			`{"zz": 1, "abc": "last"}`: true,
			`"zz":1`:                   false,
			`[100, 2.50]`:              false,
		} {
			got := h.listRunIDs(domain.ListRunsOptions{Search: search, SearchPayload: true})
			if (len(got) == 1) != want {
				t.Errorf("search %s = %v, want match %v", search, got, want)
			}
		}
	})

	t.Run("a page size above the maximum is capped, not refused or reset", func(t *testing.T) {
		h := open(t, newStore)
		const sessionCap = 500
		for i := range sessionCap + 1 {
			h.createRun(domain.CreateRunInput{ID: fmt.Sprintf("run-%04d", i)})
		}
		sessions, err := h.store.ListSessions(h.ctx, domain.ListRunsOptions{NamespaceID: nsA}, 10*sessionCap)
		if err != nil || len(sessions) != sessionCap {
			t.Fatalf("sessions = %d, %v; want the %d cap", len(sessions), err, sessionCap)
		}
	})

	t.Run("list runs sorts and pages by keyset", func(t *testing.T) {
		h := listingFixture(t, newStore)
		byWorkflow := domain.ListRunsOptions{Sort: domain.RunSortWorkflow, Limit: 2}
		if got := h.listRunIDs(byWorkflow); !slices.Equal(got, []string{"alpha-one", "gamma-three"}) {
			t.Fatalf("by workflow = %v", got)
		}
		byWorkflow.CursorValue, byWorkflow.CursorStarted, byWorkflow.CursorID = "alpha", epoch.Add(2*tick), "gamma-three"
		if got := h.listRunIDs(byWorkflow); !slices.Equal(got, []string{"beta-two", "delta-four"}) {
			t.Fatalf("by workflow, page 2 = %v", got)
		}

		byDuration := domain.ListRunsOptions{Sort: domain.RunSortDuration, Desc: true}
		if got := h.listRunIDs(byDuration); !slices.Equal(got, []string{"gamma-three", "delta-four", "beta-two", "alpha-one"}) {
			t.Fatalf("by duration = %v", got)
		}
		byDuration.CursorValue, byDuration.CursorStarted, byDuration.CursorID = "2000", epoch.Add(3*tick), "delta-four"
		if got := h.listRunIDs(byDuration); !slices.Equal(got, []string{"beta-two", "alpha-one"}) {
			t.Fatalf("by duration, page 2 = %v", got)
		}
		if got := h.listRunIDs(domain.ListRunsOptions{Sort: domain.RunSortStatus}); !slices.Equal(got, []string{"delta-four", "alpha-one", "beta-two", "gamma-three"}) {
			t.Fatalf("by status = %v", got)
		}
		if got := h.listRunIDs(domain.ListRunsOptions{Sort: domain.RunSortApp, Desc: true}); !slices.Equal(got, []string{"delta-four", "gamma-three", "alpha-one", "beta-two"}) {
			t.Fatalf("by app = %v", got)
		}
		started := domain.ListRunsOptions{Desc: true, CursorStarted: epoch.Add(2 * tick), CursorID: "gamma-three"}
		if got := h.listRunIDs(started); !slices.Equal(got, []string{"beta-two", "alpha-one"}) {
			t.Fatalf("by started, page 2 = %v", got)
		}
		if _, err := h.store.ListRuns(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, Sort: domain.RunSortDuration, CursorID: "x", CursorValue: "not-a-number"}); err == nil {
			t.Fatal("a malformed duration cursor was accepted")
		}
	})

	t.Run("status counts span every status", func(t *testing.T) {
		h := listingFixture(t, newStore)
		counts, err := h.store.RunStatusCounts(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, Status: domain.RunRunning})
		expectNoErr(t, "counts", err)
		want := map[domain.RunStatus]int{domain.RunQueued: 1, domain.RunRunning: 1, domain.RunSucceeded: 1, domain.RunFailed: 1}
		if len(counts) != len(want) {
			t.Fatalf("counts = %v, want %v", counts, want)
		}
		for st, n := range want {
			if counts[st] != n {
				t.Fatalf("counts = %v, want %v", counts, want)
			}
		}
		web, _ := h.store.RunStatusCounts(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, App: "api"})
		if len(web) != 1 || web[domain.RunRunning] != 1 {
			t.Fatalf("api counts = %v", web)
		}
	})

	t.Run("the time series buckets runs with latency percentiles", func(t *testing.T) {
		h := listingFixture(t, newStore)
		points, err := h.store.RunTimeSeries(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, Status: domain.RunRunning}, 2)
		expectNoErr(t, "series", err)
		first, second := epoch.Unix(), epoch.Unix()+2
		type slot struct {
			bucket       int64
			status       domain.RunStatus
			count        int
			sumMs, maxMs int64
		}
		var got []slot
		for _, p := range points {
			got = append(got, slot{p.BucketUnix, p.Status, p.Count, p.SumMs, p.MaxMs})
		}
		slices.SortFunc(got, func(a, b slot) int {
			if a.bucket != b.bucket {
				return int(a.bucket - b.bucket)
			}
			return strings.Compare(string(a.status), string(b.status))
		})
		want := []slot{
			{first, domain.RunQueued, 1, 0, 0}, {first, domain.RunRunning, 1, 0, 0},
			{second, domain.RunFailed, 1, 2000, 2000}, {second, domain.RunSucceeded, 1, 5000, 5000},
		}
		if !slices.Equal(got, want) {
			t.Fatalf("series = %+v, want %+v", got, want)
		}
		if points[0].BucketUnix != first || points[len(points)-1].BucketUnix != second {
			t.Fatalf("buckets are not oldest first: %+v", points)
		}
		for _, p := range points {
			if p.BucketUnix == first && (p.P50Ms != nil || p.P95Ms != nil) {
				t.Fatalf("a bucket with no finished run has percentiles: %+v", p)
			}
			if p.BucketUnix == second && (p.P50Ms == nil || *p.P50Ms != 3500 || p.P95Ms == nil || *p.P95Ms != 4850) {
				t.Fatalf("percentiles = %v / %v, want 3500 / 4850", p.P50Ms, p.P95Ms)
			}
		}
		if wide, _ := h.store.RunTimeSeries(h.ctx, domain.ListRunsOptions{NamespaceID: nsA}, 0); len(wide) != 4 {
			t.Fatalf("a zero bucket width = %+v, want one-second buckets", wide)
		}
	})

	t.Run("sessions group runs into conversations", func(t *testing.T) {
		h := listingFixture(t, newStore)
		sessions, err := h.store.ListSessions(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, Status: domain.RunFailed}, 0)
		expectNoErr(t, "sessions", err)
		names := make([]string, len(sessions))
		for i, s := range sessions {
			names[i] = s.Session
		}
		if !slices.Equal(names, []string{"delta-four", "gamma-three", "s1"}) {
			t.Fatalf("sessions = %v", names)
		}
		s1 := sessions[2]
		counts := s1.StatusCounts[domain.RunQueued] == 1 && s1.StatusCounts[domain.RunRunning] == 1 && len(s1.StatusCounts) == 2
		if s1.RunCount != 2 || !counts || !s1.FirstStartedAt.Equal(epoch) || !s1.LastStartedAt.Equal(epoch.Add(tick)) {
			t.Fatalf("s1 = %+v", s1)
		}
		if s1.AITokens == nil || *s1.AITokens != 15 || s1.AICost == nil || *s1.AICost != 0.75 {
			t.Fatalf("s1 usage = %v tokens, %v cost", s1.AITokens, s1.AICost)
		}
		if gamma := sessions[1]; gamma.AITokens != nil || gamma.AICost != nil || gamma.StatusCounts[domain.RunSucceeded] != 1 {
			t.Fatalf("gamma = %+v", gamma)
		}
		limited, _ := h.store.ListSessions(h.ctx, domain.ListRunsOptions{NamespaceID: nsA, App: "api"}, 1)
		if len(limited) != 1 || limited[0].Session != "s1" || limited[0].RunCount != 1 {
			t.Fatalf("api sessions = %+v", limited)
		}
	})
}
