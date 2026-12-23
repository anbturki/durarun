package control_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/app/control"
	"github.com/anbturki/durarun/internal/jsontest"
	"github.com/anbturki/durarun/protocol"
)

type fakeQueue struct{ enqueued, namespaces []string }

func (q *fakeQueue) Enqueue(namespaceID, runID string, _ time.Time) {
	q.enqueued = append(q.enqueued, runID)
	q.namespaces = append(q.namespaces, namespaceID)
}
func (q *fakeQueue) Ready() <-chan domain.ReadyRun { return nil }
func (q *fakeQueue) Stop()                         {}

// authedCtx is the context an authenticated request in the default namespace carries.
func authedCtx() context.Context {
	return domain.ContextWithNamespace(context.Background(), domain.DefaultNamespaceID)
}

func newController(t *testing.T) (*control.Controller, *fake.StateStore, *fakeQueue) {
	t.Helper()
	store := fake.NewStateStore(fake.NewClock(time.Now()), domain.NoReservedApps{})
	q := &fakeQueue{}
	c := control.New(control.Deps{Reserved: domain.NoReservedApps{},
		Store: store, Queue: q, IDGen: idgen.New(), Clock: fake.NewClock(time.Now()),
	})
	return c, store, q
}

func seed(t *testing.T, s *fake.StateStore, id string) {
	t.Helper()
	if _, err := s.CreateRun(authedCtx(), domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          id, WorkflowName: "order.created", App: "shop", Input: []byte(`{"x":1}`), Runner: "node-7",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
}

func TestReplaySuspendedNamespaceRefused(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil { // make it terminal
		t.Fatalf("cancel: %v", err)
	}
	now := time.Now().UTC()
	if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &now); err != nil {
		t.Fatalf("suspend: %v", err)
	}

	if _, err := c.Replay(ctx, "run-1", nil); !errors.Is(err, domain.ErrNamespaceSuspended) {
		t.Fatalf("replay on suspended namespace = %v, want ErrNamespaceSuspended", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("enqueued = %v, want none (no replay run created)", q.enqueued)
	}
}

func TestReplayCreatesFreshRun(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil { // make it terminal
		t.Fatalf("cancel: %v", err)
	}

	newID, err := c.Replay(ctx, "run-1", nil)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if newID == "" || newID == "run-1" {
		t.Fatalf("replay returned %q, want a fresh id", newID)
	}
	if len(q.enqueued) != 1 || q.enqueued[0] != newID {
		t.Fatalf("enqueued = %v, want [%s]", q.enqueued, newID)
	}
	if !slices.Equal(q.namespaces, []string{domain.DefaultNamespaceID}) {
		t.Fatalf("replay enqueued under %v, want the original's namespace", q.namespaces)
	}

	fresh, err := store.GetRun(ctx, newID)
	if err != nil {
		t.Fatalf("get fresh: %v", err)
	}
	if fresh.WorkflowName != "order.created" || fresh.App != "shop" || fresh.Runner != "node-7" {
		t.Fatalf("trigger not copied: %+v", fresh)
	}
	if !jsontest.SameJSON(t, fresh.Input, `{"x":1}`) {
		t.Fatalf("input = %s, want {\"x\":1}", fresh.Input)
	}
	if fresh.Status != domain.RunQueued {
		t.Fatalf("fresh status = %q, want queued", fresh.Status)
	}
	if fresh.ReplayOf != "run-1" {
		t.Fatalf("fresh.ReplayOf = %q, want run-1", fresh.ReplayOf)
	}
	if fresh.Session != "run-1" {
		t.Fatalf("fresh.Session = %q, want run-1 (a replay stays in the original's conversation)", fresh.Session)
	}
	// original is untouched
	if got := mustStatus(t, store, "run-1"); got != domain.RunCancelled {
		t.Fatalf("original status = %q, want cancelled", got)
	}
}

func TestReplayCopiesTriggerKindAndEventName(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "digest.nightly", App: "shop",
		Input: []byte(`{}`), EventName: "0 9 * * *", TriggerKind: domain.TriggerCron,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.CancelRun(ctx, "run-1"); err != nil { // make it terminal
		t.Fatalf("cancel: %v", err)
	}

	newID, err := c.Replay(ctx, "run-1", nil)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	fresh, err := store.GetRun(ctx, newID)
	if err != nil {
		t.Fatalf("get fresh: %v", err)
	}
	if fresh.TriggerKind != domain.TriggerCron {
		t.Fatalf("fresh.TriggerKind = %q, want cron (a replay stays classified by its origin)", fresh.TriggerKind)
	}
	if fresh.EventName != "0 9 * * *" {
		t.Fatalf("fresh.EventName = %q, want the original cron expression", fresh.EventName)
	}
}

func TestReplayWithInputOverride(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil { // make it terminal
		t.Fatalf("cancel: %v", err)
	}

	newID, err := c.Replay(ctx, "run-1", []byte(`{"x":2}`))
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	fresh, err := store.GetRun(ctx, newID)
	if err != nil {
		t.Fatalf("get fresh: %v", err)
	}
	if !jsontest.SameJSON(t, fresh.Input, `{"x":2}`) {
		t.Fatalf("input = %s, want {\"x\":2} (override)", fresh.Input)
	}
	// trigger + lineage still copied from the original
	if fresh.WorkflowName != "order.created" || fresh.ReplayOf != "run-1" {
		t.Fatalf("override lost the trigger/lineage: %+v", fresh)
	}
	// original input untouched
	orig, _ := store.GetRun(ctx, "run-1")
	if !jsontest.SameJSON(t, orig.Input, `{"x":1}`) {
		t.Fatalf("original input = %s, want {\"x\":1}", orig.Input)
	}
}

func TestReplayLineageIsQueryable(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	newID, err := c.Replay(ctx, "run-1", nil)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}

	forks, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, ReplayOf: "run-1"})
	if err != nil {
		t.Fatalf("list by replayOf: %v", err)
	}
	if len(forks) != 1 || forks[0].ID != newID {
		t.Fatalf("replayed-into set = %v, want [%s]", forks, newID)
	}
	// the original is not its own fork
	if forks[0].ReplayOf != "run-1" {
		t.Fatalf("fork.ReplayOf = %q, want run-1", forks[0].ReplayOf)
	}
}

func TestReplayOfAReplayChainsToImmediateParent(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel run-1: %v", err)
	}
	fork1, err := c.Replay(ctx, "run-1", nil)
	if err != nil {
		t.Fatalf("replay run-1: %v", err)
	}
	if err := store.CancelRun(ctx, fork1); err != nil {
		t.Fatalf("cancel fork1: %v", err)
	}
	fork2, err := c.Replay(ctx, fork1, nil)
	if err != nil {
		t.Fatalf("replay fork1: %v", err)
	}

	got, err := store.GetRun(ctx, fork2)
	if err != nil {
		t.Fatalf("get fork2: %v", err)
	}
	if got.ReplayOf != fork1 {
		t.Fatalf("fork2.ReplayOf = %q, want %q (immediate parent, not root)", got.ReplayOf, fork1)
	}

	descendants, err := store.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: domain.DefaultNamespaceID, ReplayOf: fork1})
	if err != nil {
		t.Fatalf("list by replayOf=fork1: %v", err)
	}
	if len(descendants) != 1 || descendants[0].ID != fork2 {
		t.Fatalf("replayed-into(fork1) = %v, want [%s]", descendants, fork2)
	}
}

func TestReplayRejectsNonTerminal(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1") // queued, not terminal

	if _, err := c.Replay(ctx, "run-1", nil); !errors.Is(err, domain.ErrRunNotTerminal) {
		t.Fatalf("replay = %v, want ErrRunNotTerminal", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("nothing should be enqueued, got %v", q.enqueued)
	}
}

func TestReplayMissingRun(t *testing.T) {
	c, _, _ := newController(t)
	if _, err := c.Replay(authedCtx(), "missing", nil); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("replay missing = %v, want ErrRunNotFound", err)
	}
}

func TestResumeEnqueues(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	if err := c.Pause(ctx, "run-1"); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if err := c.Resume(ctx, "run-1"); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if len(q.enqueued) != 1 || q.enqueued[0] != "run-1" {
		t.Fatalf("resume enqueued = %v, want [run-1]", q.enqueued)
	}
	if !slices.Equal(q.namespaces, []string{domain.DefaultNamespaceID}) {
		t.Fatalf("resume enqueued under %v, want the run's namespace", q.namespaces)
	}
	if got := mustStatus(t, store, "run-1"); got != domain.RunQueued {
		t.Fatalf("status = %q, want queued", got)
	}
}

func TestPauseAndCancelDelegate(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "run-1")

	if err := c.Pause(ctx, "run-1"); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if got := mustStatus(t, store, "run-1"); got != domain.RunPaused {
		t.Fatalf("status = %q, want paused", got)
	}
	if err := c.Cancel(ctx, "run-1"); err != nil { // cancel works on a paused run
		t.Fatalf("cancel: %v", err)
	}
	if got := mustStatus(t, store, "run-1"); got != domain.RunCancelled {
		t.Fatalf("status = %q, want cancelled", got)
	}
}

func addStep(t *testing.T, s *fake.StateStore, runID, name string, index int, status domain.StepStatus, output string) {
	t.Helper()
	ctx := authedCtx()
	if err := s.StartStep(ctx, domain.StartStepInput{
		RunID: runID, Name: name, Index: index, Attempt: 1, Status: domain.StepRunning, Kind: domain.StepKindRun, Input: []byte(`{"in":true}`),
	}); err != nil {
		t.Fatalf("start step %s: %v", name, err)
	}
	switch status {
	case domain.StepSucceeded:
		if err := s.CompleteStep(ctx, domain.CompleteStepInput{RunID: runID, Name: name, Attempt: 1, Output: []byte(output)}); err != nil {
			t.Fatalf("complete step %s: %v", name, err)
		}
	case domain.StepFailed:
		if err := s.FailStep(ctx, domain.FailStepInput{RunID: runID, Name: name, Attempt: 1, Error: protocol.StepError{Message: "boom"}}); err != nil {
			t.Fatalf("fail step %s: %v", name, err)
		}
	}
}

func TestRetryFromStepCarriesPriorSteps(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	addStep(t, store, "run-1", "a", 0, domain.StepSucceeded, `{"a":1}`)
	addStep(t, store, "run-1", "b", 1, domain.StepSucceeded, `{"b":2}`)
	addStep(t, store, "run-1", "c", 2, domain.StepFailed, "")
	if err := store.CancelRun(ctx, "run-1"); err != nil { // make it terminal
		t.Fatalf("cancel: %v", err)
	}

	newID, err := c.RetryFromStep(ctx, "run-1", "c")
	if err != nil {
		t.Fatalf("retry from step: %v", err)
	}
	if newID == "" || newID == "run-1" {
		t.Fatalf("retry returned %q, want a fresh id", newID)
	}
	if len(q.enqueued) != 1 || q.enqueued[0] != newID {
		t.Fatalf("enqueued = %v, want [%s]", q.enqueued, newID)
	}

	steps, err := store.ListSteps(ctx, newID)
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("carried %d steps, want 2 (a, b - not the boundary c)", len(steps))
	}
	if steps[0].Name != "a" || steps[0].Status != domain.StepSucceeded || steps[0].Kind != domain.StepKindRun || !jsontest.SameJSON(t, steps[0].Output, `{"a":1}`) {
		t.Fatalf("carried step a = %+v", steps[0])
	}
	if steps[1].Name != "b" || !jsontest.SameJSON(t, steps[1].Output, `{"b":2}`) {
		t.Fatalf("carried step b = %+v", steps[1])
	}
	if got := mustStatus(t, store, "run-1"); got != domain.RunCancelled {
		t.Fatalf("original status = %q, want cancelled (untouched)", got)
	}
	fresh, err := store.GetRun(ctx, newID)
	if err != nil {
		t.Fatalf("get fresh: %v", err)
	}
	if fresh.ReplayOf != "run-1" {
		t.Fatalf("fresh.ReplayOf = %q, want run-1", fresh.ReplayOf)
	}
}

func TestRetryFromFirstStepCarriesNothing(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "run-1")
	addStep(t, store, "run-1", "a", 0, domain.StepSucceeded, `{"a":1}`)
	addStep(t, store, "run-1", "b", 1, domain.StepFailed, "")
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	newID, err := c.RetryFromStep(ctx, "run-1", "a") // boundary is index 0
	if err != nil {
		t.Fatalf("retry from step: %v", err)
	}
	steps, err := store.ListSteps(ctx, newID)
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 0 {
		t.Fatalf("carried %d steps from the first step, want 0", len(steps))
	}
}

func TestRetryFromStepUnknownStep(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	addStep(t, store, "run-1", "a", 0, domain.StepSucceeded, `{"a":1}`)
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	if _, err := c.RetryFromStep(ctx, "run-1", "nope"); !errors.Is(err, domain.ErrStepNotFound) {
		t.Fatalf("retry unknown step = %v, want ErrStepNotFound", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("enqueued = %v, want none", q.enqueued)
	}
}

func TestRetryFromStepRejectsNonTerminal(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1") // queued, not terminal

	if _, err := c.RetryFromStep(ctx, "run-1", "a"); !errors.Is(err, domain.ErrRunNotTerminal) {
		t.Fatalf("retry on non-terminal = %v, want ErrRunNotTerminal", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("enqueued = %v, want none", q.enqueued)
	}
}

func TestRetryFromStepSuspendedNamespaceRefused(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "run-1")
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	now := time.Now().UTC()
	if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &now); err != nil {
		t.Fatalf("suspend: %v", err)
	}

	if _, err := c.RetryFromStep(ctx, "run-1", "a"); !errors.Is(err, domain.ErrNamespaceSuspended) {
		t.Fatalf("retry on suspended namespace = %v, want ErrNamespaceSuspended", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("enqueued = %v, want none", q.enqueued)
	}
}

func TestBulkReplayForksTerminalMatchesOnly(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "r1")
	seed(t, store, "r2")
	seed(t, store, "r3")
	if err := store.CancelRun(ctx, "r1"); err != nil {
		t.Fatalf("cancel r1: %v", err)
	}
	if err := store.CancelRun(ctx, "r2"); err != nil {
		t.Fatalf("cancel r2: %v", err)
	}
	// r3 stays queued (non-terminal)

	res, err := c.BulkReplay(ctx, domain.BulkReplayFilter{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("bulk replay: %v", err)
	}
	if res.Matched != 3 || res.Replayed != 2 || res.Skipped != 1 || res.Failed != 0 {
		t.Fatalf("result = %+v, want matched 3 / replayed 2 / skipped 1 / failed 0", res)
	}
	if len(q.enqueued) != 2 {
		t.Fatalf("enqueued = %v, want 2 forks", q.enqueued)
	}
}

func TestBulkReplayStatusFilterScopesSet(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "r1")
	seed(t, store, "r2")
	if _, err := store.FailRunCascade(ctx, "r1", protocol.StepError{Message: "boom"}); err != nil {
		t.Fatalf("fail r1: %v", err)
	}
	if err := store.CancelRun(ctx, "r2"); err != nil {
		t.Fatalf("cancel r2: %v", err)
	}

	res, err := c.BulkReplay(ctx, domain.BulkReplayFilter{NamespaceID: domain.DefaultNamespaceID, Status: domain.RunFailed})
	if err != nil {
		t.Fatalf("bulk replay: %v", err)
	}
	if res.Matched != 1 || res.Replayed != 1 {
		t.Fatalf("result = %+v, want only the failed run (matched 1 / replayed 1)", res)
	}
	if len(q.enqueued) != 1 {
		t.Fatalf("enqueued = %v, want 1 fork", q.enqueued)
	}
}

func TestBulkReplaySuspendedNamespaceRefused(t *testing.T) {
	ctx := authedCtx()
	c, store, q := newController(t)
	seed(t, store, "r1")
	if err := store.CancelRun(ctx, "r1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	now := time.Now().UTC()
	if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &now); err != nil {
		t.Fatalf("suspend: %v", err)
	}

	if _, err := c.BulkReplay(ctx, domain.BulkReplayFilter{NamespaceID: domain.DefaultNamespaceID}); !errors.Is(err, domain.ErrNamespaceSuspended) {
		t.Fatalf("bulk replay on suspended namespace = %v, want ErrNamespaceSuspended", err)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("enqueued = %v, want none", q.enqueued)
	}
}

func TestBulkCancelCancelsNonTerminalSkipsTerminal(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "r1")
	seed(t, store, "r2")
	seed(t, store, "r3")
	if err := store.CancelRun(ctx, "r1"); err != nil { // already terminal -> skipped
		t.Fatalf("cancel r1: %v", err)
	}

	res, err := c.BulkCancel(ctx, domain.BulkCancelFilter{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("bulk cancel: %v", err)
	}
	if res.Matched != 3 || res.Cancelled != 2 || res.Skipped != 1 || res.Failed != 0 {
		t.Fatalf("result = %+v, want matched 3 / cancelled 2 / skipped 1 / failed 0", res)
	}
	if got := mustStatus(t, store, "r2"); got != domain.RunCancelled {
		t.Fatalf("r2 status = %s, want cancelled", got)
	}
	if got := mustStatus(t, store, "r3"); got != domain.RunCancelled {
		t.Fatalf("r3 status = %s, want cancelled", got)
	}
}

func TestBulkCancelByTagScopesSet(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "r1", WorkflowName: "order.created", App: "shop", Tags: map[string]string{"customerId": "A"},
	}); err != nil {
		t.Fatalf("create r1: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "r2", WorkflowName: "order.created", App: "shop", Tags: map[string]string{"customerId": "B"},
	}); err != nil {
		t.Fatalf("create r2: %v", err)
	}

	res, err := c.BulkCancel(ctx, domain.BulkCancelFilter{
		NamespaceID: domain.DefaultNamespaceID, Tags: map[string]string{"customerId": "A"},
	})
	if err != nil {
		t.Fatalf("bulk cancel: %v", err)
	}
	if res.Matched != 1 || res.Cancelled != 1 {
		t.Fatalf("result = %+v, want only the tagged run (matched 1 / cancelled 1)", res)
	}
	if got := mustStatus(t, store, "r1"); got != domain.RunCancelled {
		t.Fatalf("r1 (customerId=A) = %s, want cancelled", got)
	}
	if got := mustStatus(t, store, "r2"); got == domain.RunCancelled {
		t.Fatalf("r2 (customerId=B) = %s, want untouched (tag did not match)", got)
	}
}

// Suspension stops new work, never the stopping of it: a namespace deleted after workflows
// was turned off still has its runs cancelled.
func TestBulkCancelCancelsInASuspendedNamespace(t *testing.T) {
	ctx := authedCtx()
	c, store, _ := newController(t)
	seed(t, store, "r1")
	now := time.Now().UTC()
	if _, _, err := store.SetNamespaceSuspended(ctx, domain.DefaultNamespaceID, &now); err != nil {
		t.Fatalf("suspend: %v", err)
	}

	res, err := c.BulkCancel(ctx, domain.BulkCancelFilter{NamespaceID: domain.DefaultNamespaceID})
	if err != nil {
		t.Fatalf("bulk cancel on suspended namespace: %v", err)
	}
	if res.Cancelled != 1 || mustStatus(t, store, "r1") != domain.RunCancelled {
		t.Fatalf("result = %+v, r1 = %s, want r1 cancelled", res, mustStatus(t, store, "r1"))
	}
}

func mustStatus(t *testing.T, s *fake.StateStore, id string) domain.RunStatus {
	t.Helper()
	run, err := s.GetRun(authedCtx(), id)
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	return run.Status
}
