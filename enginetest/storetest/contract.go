// Package storetest holds the contract every implementation of the engine's state store
// passes: the Postgres store and the in-memory fake run the same cases, so the fake
// cannot drift from the store it stands in for.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
)

// Store is what the contract drives: the state store plus the inbound delivery recorder
// the retention cases seed through, since StateStore only deletes those rows.
type Store interface {
	domain.StateStore
	RecordWebhookSourceDelivery(ctx context.Context, d domain.WebhookSourceDelivery, first domain.WebhookSourceDeliveryAttempt) error
}

// Options is what a case opens a store with.
type Options struct {
	// Namespaces exist beside the default one (slug = id, created at the clock's now).
	Namespaces []string
	// RedactKeys extends the log-field redaction denylist (comma-separated).
	RedactKeys string
}

// NewStore opens an empty store that reads time from clk, configured by opts.
type NewStore func(t *testing.T, clk domain.Clock, opts Options) Store

const (
	nsA = "ns-a"
	nsB = "ns-b"

	customRedactKey = "pin"

	workflowName = "checkout"
	appName      = "shop"
	engineA      = "engine-a"
	engineB      = "engine-b"
	leaseMs      = int64(30_000)
)

var (
	epoch = time.Date(2026, 10, 13, 9, 0, 0, 0, time.UTC)
	tick  = time.Second
)

// RunStateStoreContract runs every case against the store newStore opens.
func RunStateStoreContract(t *testing.T, newStore NewStore) {
	t.Run("runs", func(t *testing.T) { runRunCases(t, newStore) })
	t.Run("steps", func(t *testing.T) { runStepCases(t, newStore) })
	t.Run("leases", func(t *testing.T) { runLeaseCases(t, newStore) })
	t.Run("approvals", func(t *testing.T) { runApprovalCases(t, newStore) })
	t.Run("namespaces", func(t *testing.T) { runNamespaceCases(t, newStore) })
	t.Run("namespace provisioning", func(t *testing.T) { runNamespaceProvisioningCases(t, newStore) })
	t.Run("workflows", func(t *testing.T) { runWorkflowCases(t, newStore) })
	t.Run("events", func(t *testing.T) { runEventCases(t, newStore) })
	t.Run("flow control", func(t *testing.T) { runFlowCases(t, newStore) })
	t.Run("webhooks", func(t *testing.T) { runWebhookCases(t, newStore) })
	t.Run("timeline", func(t *testing.T) { runTimelineCases(t, newStore) })
	t.Run("listing", func(t *testing.T) { runListingCases(t, newStore) })
	t.Run("retention", func(t *testing.T) { runRetentionCases(t, newStore) })
}

// harness is one case's store, clock and context.
type harness struct {
	t     *testing.T
	store Store
	clk   *fake.Clock
	ctx   context.Context
}

func open(t *testing.T, newStore NewStore) *harness {
	t.Helper()
	clk := fake.NewClock(epoch)
	opts := Options{Namespaces: []string{nsA, nsB}, RedactKeys: customRedactKey}
	return &harness{t: t, store: newStore(t, clk, opts), clk: clk, ctx: context.Background()}
}

func (h *harness) now() time.Time { return h.clk.Now() }

func (h *harness) advance(d time.Duration) time.Time {
	h.clk.Advance(d)
	return h.clk.Now()
}

func (h *harness) createRun(in domain.CreateRunInput) domain.Run {
	h.t.Helper()
	if in.NamespaceID == "" {
		in.NamespaceID = nsA
	}
	if in.WorkflowName == "" {
		in.WorkflowName = workflowName
	}
	if in.App == "" {
		in.App = appName
	}
	run, err := h.store.CreateRun(h.ctx, in)
	if err != nil {
		h.t.Fatalf("create run %q: %v", in.ID, err)
	}
	return run
}

// run creates a run with defaults, then moves the clock on so the next run starts later.
func (h *harness) run(id string) domain.Run {
	h.t.Helper()
	r := h.createRun(domain.CreateRunInput{ID: id})
	h.advance(tick)
	return r
}

func (h *harness) getRun(id string) domain.Run {
	h.t.Helper()
	r, err := h.store.GetRun(h.ctx, id)
	if err != nil {
		h.t.Fatalf("get run %q: %v", id, err)
	}
	return r
}

func (h *harness) startStep(in domain.StartStepInput) {
	h.t.Helper()
	if in.Attempt == 0 {
		in.Attempt = 1
	}
	if in.Status == "" {
		in.Status = domain.StepRunning
	}
	if err := h.store.StartStep(h.ctx, in); err != nil {
		h.t.Fatalf("start step %q: %v", in.Name, err)
	}
}

func (h *harness) steps(runID string) []domain.Step {
	h.t.Helper()
	steps, err := h.store.ListSteps(h.ctx, runID)
	if err != nil {
		h.t.Fatalf("list steps %q: %v", runID, err)
	}
	return steps
}

func (h *harness) step(runID, name string) domain.Step {
	h.t.Helper()
	for _, s := range h.steps(runID) {
		if s.Name == name {
			return s
		}
	}
	h.t.Fatalf("run %q has no step %q", runID, name)
	return domain.Step{}
}

func (h *harness) timeline(runID string) []domain.TimelineFrame {
	h.t.Helper()
	frames, err := h.store.ListRunTimeline(h.ctx, domain.ListRunTimelineOptions{RunID: runID})
	if err != nil {
		h.t.Fatalf("list timeline %q: %v", runID, err)
	}
	return frames
}

// runStatuses is the run_status frames of a run, in order.
func (h *harness) runStatuses(runID string) []domain.RunStatusPayload {
	h.t.Helper()
	var out []domain.RunStatusPayload
	for _, f := range h.timeline(runID) {
		if f.Kind != domain.TimelineKindRunStatus {
			continue
		}
		var p domain.RunStatusPayload
		mustUnmarshal(h.t, f.Payload, &p)
		out = append(out, p)
	}
	return out
}

// stepStatuses is the step_status frames of a run, in order.
func (h *harness) stepStatuses(runID string) []domain.StepStatusPayload {
	h.t.Helper()
	var out []domain.StepStatusPayload
	for _, f := range h.timeline(runID) {
		if f.Kind != domain.TimelineKindStepStatus {
			continue
		}
		var p domain.StepStatusPayload
		mustUnmarshal(h.t, f.Payload, &p)
		out = append(out, p)
	}
	return out
}

func mustUnmarshal(t *testing.T, raw json.RawMessage, v any) {
	t.Helper()
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("unmarshal %s: %v", raw, err)
	}
}

// sameJSON compares two JSON documents by value: Postgres jsonb re-serializes with its
// own spacing and key order.
func sameJSON(got json.RawMessage, want string) bool {
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}

func expectJSON(t *testing.T, what string, got json.RawMessage, want string) {
	t.Helper()
	if !sameJSON(got, want) {
		t.Fatalf("%s = %s, want %s", what, got, want)
	}
}

func expectErr(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("%s: err = %v, want %v", what, err, want)
	}
}

func expectNoErr(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

func expectTime(t *testing.T, what string, got *time.Time, want time.Time) {
	t.Helper()
	if got == nil || !got.Equal(want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func expectMs(t *testing.T, what string, got *int64, want time.Duration) {
	t.Helper()
	if got == nil || *got != want.Milliseconds() {
		t.Fatalf("%s = %v, want %d", what, got, want.Milliseconds())
	}
}

func ptr[T any](v T) *T { return &v }

func runIDs(runs []domain.Run) []string {
	ids := make([]string, len(runs))
	for i, r := range runs {
		ids[i] = r.ID
	}
	return ids
}
