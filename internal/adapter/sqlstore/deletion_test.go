package sqlstore_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// seedNamespaceSpread seeds one namespace with a run (+ step, approval), an event, a
// webhook delivery (+ attempt), and a control-action audit row - one row in every table
// the purge/erase primitives touch.
func seedNamespaceSpread(t *testing.T, ctx context.Context, s *sqlstore.Store, ns string, at time.Time) {
	t.Helper()
	runID := ns + "-run"
	if _, err := s.CreateRun(ctx, domain.CreateRunInput{ID: runID, NamespaceID: ns, WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run %s: %v", ns, err)
	}
	if err := s.StartStep(ctx, domain.StartStepInput{RunID: runID, Name: "s", Index: 0, Attempt: 1, Status: domain.StepRunning}); err != nil {
		t.Fatalf("start step %s: %v", ns, err)
	}
	if err := s.CompleteStep(ctx, domain.CompleteStepInput{RunID: runID, Name: "s", Attempt: 1}); err != nil {
		t.Fatalf("complete step %s: %v", ns, err)
	}
	if _, err := s.CreateApproval(ctx, domain.CreateApprovalInput{ID: ns + "-appr", NamespaceID: ns, RunID: runID, Tool: "t", RequestedAt: at}); err != nil {
		t.Fatalf("approval %s: %v", ns, err)
	}
	if _, err := s.CompleteRun(ctx, runID, []byte(`"ok"`)); err != nil {
		t.Fatalf("complete run %s: %v", ns, err)
	}
	if err := s.PersistEvent(ctx, domain.EventRecord{ID: ns + "-evt", NamespaceID: ns, Name: "evt", Source: domain.EventSourceAPI, ReceivedAt: at}); err != nil {
		t.Fatalf("event %s: %v", ns, err)
	}
	if _, err := s.EnqueueWebhookDelivery(ctx, domain.WebhookDelivery{
		ID: ns + "-del", NamespaceID: ns, URL: "https://x.test", EventType: domain.RunFinishedEvent,
		Payload: []byte(`{"k":"v"}`), Status: domain.DeliverySucceeded, MaxAttempts: 3, CreatedAt: at, UpdatedAt: at,
	}); err != nil {
		t.Fatalf("delivery %s: %v", ns, err)
	}
	if err := s.RecordWebhookAttempt(ctx, domain.WebhookDeliveryAttempt{
		ID: ns + "-att", DeliveryID: ns + "-del", NamespaceID: ns, Attempt: 1, Outcome: domain.AttemptSucceeded, CreatedAt: at,
	}); err != nil {
		t.Fatalf("attempt %s: %v", ns, err)
	}
	if err := s.RecordControlAction(ctx, domain.ControlAction{ID: ns + "-ctl", NamespaceID: ns, Action: domain.ControlCancel, RunID: runID, CreatedAt: at}); err != nil {
		t.Fatalf("control action %s: %v", ns, err)
	}
}

func namespaceRunCount(t *testing.T, ctx context.Context, s *sqlstore.Store, ns string) int {
	t.Helper()
	runs, err := s.ListRuns(ctx, domain.ListRunsOptions{NamespaceID: ns})
	if err != nil {
		t.Fatalf("list runs %s: %v", ns, err)
	}
	return len(runs)
}

func namespaceControlCount(t *testing.T, ctx context.Context, s *sqlstore.Store, ns string) int {
	t.Helper()
	acts, err := s.ListControlActions(ctx, domain.ListControlActionsOptions{NamespaceID: ns})
	if err != nil {
		t.Fatalf("list control actions %s: %v", ns, err)
	}
	return len(acts)
}

// PurgeNamespaceData with a zero cutoff removes all of one namespace's run/event/
// delivery data and cascades steps + attempts, keeps its audit log and config, and
// never touches a different namespace.
func TestPurgeNamespaceDataIsolationAndCascade(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedNamespaceSpread(t, ctx, store, "ns-a", at)
	seedNamespaceSpread(t, ctx, store, "ns-b", at)

	counts, err := store.PurgeNamespaceData(ctx, "ns-a", time.Time{}, nil)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if counts.Runs != 1 || counts.Events != 1 || counts.Deliveries != 1 || counts.Approvals != 1 {
		t.Fatalf("counts = %+v, want 1 of each", counts)
	}

	if n := namespaceRunCount(t, ctx, store, "ns-a"); n != 0 {
		t.Fatalf("ns-a runs after purge = %d, want 0", n)
	}
	if steps, _ := store.ListSteps(ctx, "ns-a-run"); len(steps) != 0 {
		t.Fatalf("ns-a steps after purge = %d, want 0 (cascade)", len(steps))
	}
	if _, err := store.GetApproval(ctx, "ns-a-appr"); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("ns-a approval err = %v, want ErrApprovalNotFound", err)
	}
	if _, _, err := store.GetWebhookDelivery(ctx, "ns-a-del"); !errors.Is(err, domain.ErrWebhookDeliveryNotFound) {
		t.Fatalf("ns-a delivery err = %v, want ErrWebhookDeliveryNotFound", err)
	}
	events, _ := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: "ns-a"})
	if len(events) != 0 {
		t.Fatalf("ns-a events after purge = %d, want 0", len(events))
	}
	// The audit log is retained by a purge (only a full erasure clears it).
	if n := namespaceControlCount(t, ctx, store, "ns-a"); n != 1 {
		t.Fatalf("ns-a control actions after purge = %d, want 1 (retained)", n)
	}

	// ns-b is entirely untouched.
	if n := namespaceRunCount(t, ctx, store, "ns-b"); n != 1 {
		t.Fatalf("ns-b runs = %d, want 1 (untouched)", n)
	}
	if _, _, err := store.GetWebhookDelivery(ctx, "ns-b-del"); err != nil {
		t.Fatalf("ns-b delivery should survive: %v", err)
	}
	if _, err := store.GetApproval(ctx, "ns-b-appr"); err != nil {
		t.Fatalf("ns-b approval should survive: %v", err)
	}
	if n := namespaceControlCount(t, ctx, store, "ns-b"); n != 1 {
		t.Fatalf("ns-b control actions = %d, want 1 (untouched)", n)
	}
}

// A tag-scoped purge deletes only runs matching every tag (and their cascaded children:
// steps, approvals), and leaves non-matching runs, events, and deliveries intact.
func TestPurgeNamespaceDataByTags(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedNamespaceSpread(t, ctx, store, "ns", at)

	// A run tagged {tier:free} is the purge target; a run tagged {tier:paid} must survive.
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		ID: "free-run", NamespaceID: "ns", WorkflowName: "w", App: "a", Tags: map[string]string{"tier": "free"},
	}); err != nil {
		t.Fatalf("create free run: %v", err)
	}
	if _, err := store.CompleteRun(ctx, "free-run", []byte(`"ok"`)); err != nil {
		t.Fatalf("complete free run: %v", err)
	}
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		ID: "paid-run", NamespaceID: "ns", WorkflowName: "w", App: "a", Tags: map[string]string{"tier": "paid"},
	}); err != nil {
		t.Fatalf("create paid run: %v", err)
	}

	counts, err := store.PurgeNamespaceData(ctx, "ns", time.Time{}, map[string]string{"tier": "free"})
	if err != nil {
		t.Fatalf("tag purge: %v", err)
	}
	if counts.Runs != 1 {
		t.Fatalf("purged runs = %d, want 1 (only the free-tagged run)", counts.Runs)
	}
	// Events and deliveries are input-scoped, not run-tagged: a tag purge never touches them.
	if counts.Events != 0 || counts.Deliveries != 0 {
		t.Fatalf("tag purge touched events=%d deliveries=%d, want 0 both", counts.Events, counts.Deliveries)
	}
	if _, err := store.GetRun(ctx, "free-run"); !errors.Is(err, domain.ErrRunNotFound) {
		t.Fatalf("free-run err = %v, want ErrRunNotFound", err)
	}
	if _, err := store.GetRun(ctx, "paid-run"); err != nil {
		t.Fatalf("paid-run should survive a tier:free purge: %v", err)
	}
	// The untagged seed run and its event/delivery are untouched by a tag purge.
	if _, err := store.GetRun(ctx, "ns-run"); err != nil {
		t.Fatalf("untagged seed run should survive: %v", err)
	}
	events, _ := store.ListEvents(ctx, domain.ListEventsOptions{NamespaceID: "ns"})
	if len(events) != 1 {
		t.Fatalf("events after tag purge = %d, want 1 (untouched)", len(events))
	}
	if _, _, err := store.GetWebhookDelivery(ctx, "ns-del"); err != nil {
		t.Fatalf("delivery should survive a tag purge: %v", err)
	}
}

// A cutoff purge removes only data older than the cutoff, leaving recent runs and the
// audit log intact.
func TestPurgeNamespaceDataCutoff(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "old", NamespaceID: "ns", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create old: %v", err)
	}
	if _, err := store.CompleteRun(ctx, "old", []byte(`"ok"`)); err != nil {
		t.Fatalf("complete old: %v", err)
	}
	if err := store.PersistEvent(ctx, domain.EventRecord{ID: "old-evt", NamespaceID: "ns", Name: "e", Source: domain.EventSourceAPI, ReceivedAt: old}); err != nil {
		t.Fatalf("old event: %v", err)
	}

	// The store's clock is time.Now(), so a cutoff of "one hour ahead" catches the
	// just-created run/event but a far-past cutoff catches nothing.
	future := time.Now().Add(time.Hour)
	counts, err := store.PurgeNamespaceData(ctx, "ns", future, nil)
	if err != nil {
		t.Fatalf("purge cutoff: %v", err)
	}
	if counts.Runs != 1 {
		t.Fatalf("purged runs = %d, want 1", counts.Runs)
	}
	if n := namespaceRunCount(t, ctx, store, "ns"); n != 0 {
		t.Fatalf("runs after cutoff purge = %d, want 0", n)
	}
}

// A cutoff purge never removes a non-terminal run (it has no ended_at), matching the
// global sweep.
func TestPurgeNamespaceDataCutoffSkipsNonTerminal(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{ID: "live", NamespaceID: "ns", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create live: %v", err)
	}
	counts, err := store.PurgeNamespaceData(ctx, "ns", time.Now().Add(time.Hour), nil)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if counts.Runs != 0 {
		t.Fatalf("purged runs = %d, want 0 (non-terminal skipped)", counts.Runs)
	}
	if n := namespaceRunCount(t, ctx, store, "ns"); n != 1 {
		t.Fatalf("live run should survive: got %d runs", n)
	}
}

// EraseNamespaceData removes everything a purge does PLUS the audit log and config, and
// still never touches a different namespace.
func TestEraseNamespaceDataIsolation(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedNamespaceSpread(t, ctx, store, "ns-a", at)
	seedNamespaceSpread(t, ctx, store, "ns-b", at)

	counts, err := store.EraseNamespaceData(ctx, "ns-a")
	if err != nil {
		t.Fatalf("erase: %v", err)
	}
	if counts.ControlActions != 1 {
		t.Fatalf("erased control actions = %d, want 1", counts.ControlActions)
	}
	if counts.Runs != 1 || counts.Total < 5 {
		t.Fatalf("erase counts = %+v, want runs=1 and total>=5", counts)
	}

	if n := namespaceRunCount(t, ctx, store, "ns-a"); n != 0 {
		t.Fatalf("ns-a runs after erase = %d, want 0", n)
	}
	if n := namespaceControlCount(t, ctx, store, "ns-a"); n != 0 {
		t.Fatalf("ns-a control actions after erase = %d, want 0 (erased)", n)
	}

	// ns-b is entirely untouched.
	if n := namespaceRunCount(t, ctx, store, "ns-b"); n != 1 {
		t.Fatalf("ns-b runs = %d, want 1 (untouched)", n)
	}
	if n := namespaceControlCount(t, ctx, store, "ns-b"); n != 1 {
		t.Fatalf("ns-b control actions = %d, want 1 (untouched)", n)
	}
}

// The two ingress kinds must erase identically, and both must actually go: the inbound
// delivery logs hold raw customer payloads
// credentials, so an erasure that skipped either would leave behind exactly the data an
// erasure exists to remove.
func TestEraseNamespaceDataClearsIngressSourcesAndLogs(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	seedIngress := func(ns string) {
		t.Helper()
		if err := store.CreateWebhookSource(ctx, source(ns+"-ws", ns, "tok-"+ns, at)); err != nil {
			t.Fatalf("webhook source %s: %v", ns, err)
		}
		if err := store.RecordWebhookSourceDelivery(ctx,
			sourceDelivery(ns+"-wsd", ns, ns+"-ws", domain.SourceDeliveryIngested, at),
			firstAttempt(ns+"-wsda", ns+"-wsd", ns, domain.SourceDeliveryIngested, at)); err != nil {
			t.Fatalf("webhook source delivery %s: %v", ns, err)
		}
	}
	seedIngress("ns-a")
	seedIngress("ns-b")

	if _, err := store.EraseNamespaceData(ctx, "ns-a"); err != nil {
		t.Fatalf("erase: %v", err)
	}

	if _, err := store.GetWebhookSource(ctx, "ns-a-ws"); !errors.Is(err, domain.ErrWebhookSourceNotFound) {
		t.Fatalf("ns-a webhook source err = %v, want ErrWebhookSourceNotFound", err)
	}
	if _, _, err := store.GetWebhookSourceDelivery(ctx, "ns-a-wsd"); !errors.Is(err, domain.ErrWebhookSourceDeliveryNotFound) {
		t.Fatalf("ns-a webhook source delivery err = %v, want ErrWebhookSourceDeliveryNotFound", err)
	}

	if _, _, err := store.GetWebhookSourceDelivery(ctx, "ns-b-wsd"); err != nil {
		t.Fatalf("ns-b webhook source delivery should survive: %v", err)
	}
}

// Erase is idempotent: a second run deletes nothing.
func TestEraseNamespaceDataIdempotent(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	seedNamespaceSpread(t, ctx, store, "ns", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if _, err := store.EraseNamespaceData(ctx, "ns"); err != nil {
		t.Fatalf("first erase: %v", err)
	}
	counts, err := store.EraseNamespaceData(ctx, "ns")
	if err != nil {
		t.Fatalf("second erase: %v", err)
	}
	if counts.Total != 0 {
		t.Fatalf("second erase total = %d, want 0 (idempotent)", counts.Total)
	}
}

// TestPurgeNamespaceDataClearsBothInboundDeliveryLogs: a purge once covered the
// outbound webhook_delivery table but neither inbound log, so a tenant asking to purge
// their data kept the payloads they had sent us - which is the class of data a purge is
// asked for most often. The sources themselves stay: a purge removes data, not
// configuration.
func TestPurgeNamespaceDataClearsTheInboundDeliveryLog(t *testing.T) {
	ctx := context.Background()
	store := openStore(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	seedIngress := func(ns string) {
		t.Helper()
		if err := store.CreateWebhookSource(ctx, source(ns+"-ws", ns, "tok-"+ns, at)); err != nil {
			t.Fatalf("webhook source %s: %v", ns, err)
		}
		if err := store.RecordWebhookSourceDelivery(ctx,
			sourceDelivery(ns+"-wsd", ns, ns+"-ws", domain.SourceDeliveryIngested, at),
			firstAttempt(ns+"-wsda", ns+"-wsd", ns, domain.SourceDeliveryIngested, at)); err != nil {
			t.Fatalf("webhook source delivery %s: %v", ns, err)
		}
	}
	seedIngress("ns-a")
	seedIngress("ns-b")

	counts, err := store.PurgeNamespaceData(ctx, "ns-a", time.Time{}, nil)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if counts.SourceDeliveries != 1 {
		t.Errorf("SourceDeliveries = %d, want 1", counts.SourceDeliveries)
	}
	if counts.Total() != counts.Runs+counts.Events+counts.Deliveries+counts.SourceDeliveries+counts.Approvals {
		t.Error("the total does not include the inbound deliveries")
	}

	if _, _, err := store.GetWebhookSourceDelivery(ctx, "ns-a-wsd"); !errors.Is(err, domain.ErrWebhookSourceDeliveryNotFound) {
		t.Errorf("ns-a webhook source delivery err = %v, want ErrWebhookSourceDeliveryNotFound", err)
	}

	// The sources survive: a purge is not an erasure, and a tenant purging last month's
	// payloads is not asking to stop consuming.
	if _, err := store.GetWebhookSource(ctx, "ns-a-ws"); err != nil {
		t.Errorf("ns-a webhook source should survive a purge: %v", err)
	}

	if _, _, err := store.GetWebhookSourceDelivery(ctx, "ns-b-wsd"); err != nil {
		t.Errorf("ns-b webhook source delivery should survive: %v", err)
	}
}

// sealedSecretLen reads a sealed-secret column straight from the table, past the store's
// deleted_at filter, so a test can see whether a deleted row still holds its secret.
func sealedSecretLen(t *testing.T, dsn, table, column, id string) int {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	var n int
	if err := db.QueryRow(`SELECT octet_length(`+column+`) FROM `+table+` WHERE id = $1`, id).Scan(&n); err != nil {
		t.Fatalf("read %s.%s for %s: %v", table, column, id, err)
	}
	return n
}
