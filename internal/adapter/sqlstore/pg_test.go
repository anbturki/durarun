package sqlstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/protocol"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func openPG(t *testing.T, clk domain.Clock) *sqlstore.Store {
	t.Helper()
	return testpg.Open(t, clk)
}

// openPGWith is openPG for a test that needs a store option.
func openPGWith(t *testing.T, clk domain.Clock, opts ...sqlstore.Option) *sqlstore.Store {
	t.Helper()
	return testpg.Open(t, clk, opts...)
}

// openPGShared resets once and hands back the DSN alongside the store, for a test that
// opens a SECOND handle on the same database - a second engine racing the first, or a
// reopen proving the data survived. Resetting per-handle would empty it between them.
func openPGShared(t *testing.T, clk domain.Clock) (*sqlstore.Store, string) {
	t.Helper()
	return testpg.Open(t, clk), testpg.DSN(t)
}

// Two engines booting against one fresh database must both succeed: the advisory
// lock makes one run the migrations while the other waits and sees them applied.
// Without it, the second instance's schema_migrations insert collides and it fails
// to start.
func TestPostgresConcurrentStartupMigratesOnce(t *testing.T) {
	dsn := testpg.DSN(t)
	testpg.Drop(t, dsn)
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))

	const engines = 4
	var wg sync.WaitGroup
	errs := make([]error, engines)
	for i := 0; i < engines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			store, err := sqlstore.OpenPostgres(dsn, clk, sqlstore.WithReservedApps(domain.NoReservedApps{}), sqlstore.WithResidentRunners(domain.NoResidentRunners{}))
			if err != nil {
				errs[i] = err
				return
			}
			_ = store.Close()
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("engine %d failed to start concurrently: %v", i, err)
		}
	}
}

func TestPostgresRunAndStepLifecycle(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC)
	clk := fake.NewClock(t0)
	store := openPG(t, clk)

	input := json.RawMessage(`{"orderId":"A1","nested":{"x":[1,2,3]},"flag":true}`)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "run-1", WorkflowName: "order.created", App: "order-app", Input: input,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("get run: %v", err)
	}
	assertJSONEqual(t, input, run.Input)
	if !run.StartedAt.Equal(t0) {
		t.Fatalf("started_at = %s, want %s", run.StartedAt, t0)
	}
	if loc := run.StartedAt.Location(); loc != time.UTC {
		t.Fatalf("started_at location = %s, want UTC", loc)
	}

	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	clk.Advance(1500 * time.Millisecond)
	out := json.RawMessage(`{"charged":true}`)
	if err := store.CompleteStep(ctx, domain.CompleteStepInput{
		RunID: "run-1", Name: "charge", Attempt: 1, Output: out,
	}); err != nil {
		t.Fatalf("complete step: %v", err)
	}

	steps, err := store.ListSteps(ctx, "run-1")
	if err != nil {
		t.Fatalf("list steps: %v", err)
	}
	if len(steps) != 1 {
		t.Fatalf("got %d steps, want 1", len(steps))
	}
	assertJSONEqual(t, out, steps[0].Output)
	if steps[0].DurationMs == nil || *steps[0].DurationMs != 1500 {
		t.Fatalf("duration_ms = %v, want 1500", steps[0].DurationMs)
	}
}

func TestPostgresLeaseContention(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	a, err := store.ClaimRun(ctx, "run-1", "engine-a", 60_000)
	if err != nil || !a.Claimed {
		t.Fatalf("engine-a claim = (%+v, %v), want claimed", a, err)
	}
	b, err := store.ClaimRun(ctx, "run-1", "engine-b", 60_000)
	if err != nil || b.Claimed {
		t.Fatalf("engine-b claim = (%+v, %v), want NOT claimed", b, err)
	}
	if err := store.ReleaseRun(ctx, "run-1", "engine-a"); err != nil {
		t.Fatalf("release: %v", err)
	}
	b2, err := store.ClaimRun(ctx, "run-1", "engine-b", 60_000)
	if err != nil || !b2.Claimed {
		t.Fatalf("engine-b reclaim = (%+v, %v), want claimed after release", b2, err)
	}
}

func TestPostgresWakeEventWaiters(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "await", Index: 0, Attempt: 1, Status: domain.StepWaiting, EventName: "approved",
	}); err != nil {
		t.Fatalf("start waiting step: %v", err)
	}

	woke, err := store.WakeEventWaiters(ctx, domain.DefaultNamespaceID, "approved", []byte(`{"ok":true}`), matchAll)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if len(woke) != 1 || woke[0] != "run-1" {
		t.Fatalf("woke = %v, want [run-1]", woke)
	}
	steps, _ := store.ListSteps(ctx, "run-1")
	if steps[0].Status != domain.StepSucceeded {
		t.Fatalf("waiting step status = %s, want succeeded", steps[0].Status)
	}
	assertJSONEqual(t, json.RawMessage(`{"ok":true}`), steps[0].Output)
}

func TestPostgresCancelRun(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	if err := store.CancelRun(ctx, "run-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	run, _ := store.GetRun(ctx, "run-1")
	if run.Status != domain.RunCancelled {
		t.Fatalf("run status = %s, want cancelled", run.Status)
	}
	steps, _ := store.ListSteps(ctx, "run-1")
	if steps[0].Status != domain.StepCancelled {
		t.Fatalf("step status = %s, want cancelled", steps[0].Status)
	}
	if err := store.CancelRun(ctx, "run-1"); !errors.Is(err, domain.ErrRunTerminal) {
		t.Fatalf("re-cancel err = %v, want ErrRunTerminal", err)
	}
}

func TestPostgresRegisterUpsertAndResolve(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://old/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r1: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r1", URL: "http://r1/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("re-register r1: %v", err)
	}
	if err := store.Register(ctx, domain.RunnerRegistration{NamespaceID: domain.DefaultNamespaceID, App: "app", RunnerID: "r2", URL: "http://r2/invoke", Workflows: []string{testWorkflow}}); err != nil {
		t.Fatalf("register r2: %v", err)
	}

	if url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "r1"); err != nil || url != "http://r1/invoke" {
		t.Fatalf("pinned resolve = (%q, %v), want http://r1/invoke", url, err)
	}
	pool := map[string]bool{"http://r1/invoke": true, "http://r2/invoke": true}
	for i := 0; i < 10; i++ {
		url, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "")
		if err != nil || !pool[url] {
			t.Fatalf("anycast resolve = (%q, %v), want a pool member", url, err)
		}
	}
	if _, err := store.ResolveRunnerURL(ctx, domain.DefaultNamespaceID, "app", testWorkflow, "missing"); !errors.Is(err, domain.ErrRunnerNotFound) {
		t.Fatalf("missing pin err = %v, want ErrRunnerNotFound", err)
	}
}

func TestPostgresWorkflowUpsert(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	def := domain.WorkflowDefinition{
		NamespaceID: domain.DefaultNamespaceID,
		Name:        "order.created", App: "order-app",
		Retry: domain.RetryPolicy{MaxAttempts: 3, Backoff: domain.BackoffExponential},
	}
	if err := store.RegisterWorkflow(ctx, def); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	def.Retry.MaxAttempts = 5
	if err := store.RegisterWorkflow(ctx, def); err != nil {
		t.Fatalf("re-register workflow: %v", err)
	}
	got, err := store.GetWorkflow(ctx, domain.DefaultNamespaceID, "order-app", "order.created")
	if err != nil {
		t.Fatalf("get workflow: %v", err)
	}
	if got.Retry.MaxAttempts != 5 {
		t.Fatalf("max_attempts = %d, want 5 (upserted)", got.Retry.MaxAttempts)
	}
}

func TestPostgresFailStepRoundTrip(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "run-1", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := store.StartStep(ctx, domain.StartStepInput{
		RunID: "run-1", Name: "charge", Index: 0, Attempt: 1, Status: domain.StepRunning,
	}); err != nil {
		t.Fatalf("start step: %v", err)
	}
	if err := store.FailStep(ctx, domain.FailStepInput{
		RunID: "run-1", Name: "charge", Attempt: 1,
		Error: protocol.StepError{Message: "card declined"},
	}); err != nil {
		t.Fatalf("fail step: %v", err)
	}
	steps, _ := store.ListSteps(ctx, "run-1")
	if steps[0].Status != domain.StepFailed {
		t.Fatalf("step status = %s, want failed", steps[0].Status)
	}
	if steps[0].Error == nil || steps[0].Error.Message != "card declined" {
		t.Fatalf("step error = %+v, want jsonb-stored 'card declined'", steps[0].Error)
	}
}

// TestPostgresWebhookRoundTrip exercises the webhook tables against a real Postgres,
// since their BYTEA (secret_enc), JSONB (payload, event_kinds), and BOOLEAN (enabled)
// columns are each the first of their kind in the schema and so are not transitively
// covered by any other Postgres test.
func TestPostgresWebhookRoundTrip(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	at := clk.Now()

	// secret_enc bytes include 0x00 and 0xFF to prove BYTEA survives a binary round
	// trip (a TEXT column would corrupt these); BOOLEAN enabled must come back true.
	rec := source("r1", "namespace-a", "token-pg", at)
	rec.SecretEnc = []byte{0x00, 0x01, 0xFF, 0x7F, 0x80}
	if err := store.CreateWebhookSource(ctx, rec); err != nil {
		t.Fatalf("create source: %v", err)
	}
	gotRec, err := store.GetWebhookSourceByToken(ctx, "token-pg")
	if err != nil {
		t.Fatalf("get by token: %v", err)
	}
	if !bytes.Equal(gotRec.SecretEnc, rec.SecretEnc) {
		t.Fatalf("secret_enc = %v, want %v (BYTEA must survive 0x00/0xFF)", gotRec.SecretEnc, rec.SecretEnc)
	}
	if !gotRec.Enabled || gotRec.Scheme != domain.SchemeHMACSHA256 {
		t.Fatalf("source round-trip lost enabled/scheme: %+v", gotRec)
	}

	// event_kinds is JSONB; assert the set round-trips in order.
	kinds := []domain.WebhookEventType{domain.RunFailedEvent, domain.RunSucceededEvent}
	if err := store.CreateWebhookEndpoint(ctx, endpoint("e1", "namespace-a", "shop", kinds, at)); err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	eps, err := store.ListWebhookEndpoints(ctx, "namespace-a")
	if err != nil || len(eps) != 1 {
		t.Fatalf("list endpoints = (%d, %v), want 1", len(eps), err)
	}
	if !reflect.DeepEqual(eps[0].EventTypes, kinds) {
		t.Fatalf("event_kinds = %v, want %v (JSONB round-trip)", eps[0].EventTypes, kinds)
	}

	// payload is JSONB; enqueue -> due -> claim -> settle proves the delivery lifecycle
	// and the JSONB body survive Postgres.
	d := delivery("d1", "namespace-a", domain.DeliveryPending, at)
	if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
		t.Fatalf("enqueue delivery: %v", err)
	}
	claimed, err := store.ClaimDueWebhookDeliveries(ctx, domain.ClaimWebhookDeliveriesInput{
		Owner: "engine-a", Lease: 30 * time.Second, Now: at.Add(time.Minute), Limit: 10, EndpointConcurrency: 4,
	})
	if err != nil || len(claimed) != 1 || claimed[0].ID != "d1" {
		t.Fatalf("claimed = (%+v, %v), want [d1]", claimed, err)
	}
	if err := store.SettleWebhookDelivery(ctx, "d1", "engine-a", domain.DeliverySucceeded, 1, nil); err != nil {
		t.Fatalf("settle: %v", err)
	}
	got, _, err := store.GetWebhookDelivery(ctx, "d1")
	if err != nil {
		t.Fatalf("get delivery: %v", err)
	}
	if got.Status != domain.DeliverySucceeded || got.Attempts != 1 {
		t.Fatalf("delivery = %+v, want succeeded/1 attempt", got)
	}
	assertJSONEqual(t, d.Payload, got.Payload)
}

func TestPostgresWebhookDuplicateTokenIsConflict(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	at := clk.Now()

	if err := store.CreateWebhookSource(ctx, source("r1", "namespace-a", "dup-token", at)); err != nil {
		t.Fatalf("first create: %v", err)
	}
	// Proves the Postgres unique-violation detector (SQLSTATE 23505) translates to the
	// typed conflict, not a raw pgconn error.
	err := store.CreateWebhookSource(ctx, source("r2", "namespace-b", "dup-token", at))
	if !errors.Is(err, domain.ErrWebhookTokenTaken) {
		t.Fatalf("duplicate token err = %v, want ErrWebhookTokenTaken", err)
	}
}

func TestPostgresWebhookRedeliver(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)
	at := clk.Now()

	d := delivery("d1", "namespace-a", domain.DeliveryExhausted, at)
	d.Attempts = d.MaxAttempts
	if _, err := store.EnqueueWebhookDelivery(ctx, d); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if err := store.RedeliverWebhookDelivery(ctx, "namespace-a", "d1", at.Add(time.Hour)); err != nil {
		t.Fatalf("redeliver: %v", err)
	}
	got, _, err := store.GetWebhookDelivery(ctx, "d1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != domain.DeliveryPending || got.MaxAttempts <= d.MaxAttempts {
		t.Fatalf("redelivered = %+v, want pending with a grown budget", got)
	}
}

// TestPostgresClaimConcurrencyCapUnderConcurrentClaims: concurrent claims on
// different runs in one (namespace, workflow, concurrency_key) scope with limit 1
// must admit exactly one - the per-scope advisory lock serializes the count+claim
// that READ COMMITTED alone lets race past the cap.
func TestPostgresClaimConcurrencyCapUnderConcurrentClaims(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	const runs = 8
	ids := make([]string, runs)
	for i := range ids {
		ids[i] = "cap-" + strconv.Itoa(i)
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          ids[i], WorkflowName: "w", App: "a", ConcurrencyKey: "k", ConcurrencyLimit: 1,
		}); err != nil {
			t.Fatalf("create %s: %v", ids[i], err)
		}
	}

	results := make([]domain.ClaimResult, runs)
	errs := make([]error, runs)
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			results[i], errs[i] = store.ClaimRun(ctx, id, "engine-"+id, 60_000)
		}(i, id)
	}
	wg.Wait()

	claimed, winner := 0, ""
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("claim %s: %v", ids[i], errs[i])
		}
		if results[i].Claimed {
			claimed++
			winner = ids[i]
			continue
		}
		if !results[i].Requeue {
			t.Fatalf("loser %s = %+v, want a requeue", ids[i], results[i])
		}
	}
	if claimed != 1 {
		t.Fatalf("claimed = %d, want exactly 1 (limit 1 scope)", claimed)
	}

	// Releasing the winner frees the slot for the next claim through the same path.
	if err := store.ReleaseRun(ctx, winner, "engine-"+winner); err != nil {
		t.Fatalf("release: %v", err)
	}
	next := ids[0]
	if next == winner {
		next = ids[1]
	}
	if res, err := store.ClaimRun(ctx, next, "engine-"+next, 60_000); err != nil || !res.Claimed {
		t.Fatalf("post-release claim = (%+v, %v), want claimed", res, err)
	}
}

// TestPostgresNamespaceCapUnderConcurrentClaims proves the namespace-scoped advisory
// lock stops overshoot on the READ COMMITTED dialect: with a namespace limit of 1 and
// runs spread across distinct (workflow, key) scopes - so the per-workflow cap never
// applies - exactly one concurrent claim wins.
func TestPostgresNamespaceCapUnderConcurrentClaims(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	if err := store.SetNamespaceConcurrencyLimit(ctx, domain.DefaultNamespaceID, 1); err != nil {
		t.Fatalf("set namespace limit: %v", err)
	}

	const runs = 8
	ids := make([]string, runs)
	for i := range ids {
		ids[i] = "nscap-" + strconv.Itoa(i)
		if _, err := store.CreateRun(ctx, domain.CreateRunInput{
			NamespaceID: domain.DefaultNamespaceID,
			ID:          ids[i], WorkflowName: "w", App: "a",
			ConcurrencyKey: "k-" + strconv.Itoa(i), ConcurrencyLimit: 0,
		}); err != nil {
			t.Fatalf("create %s: %v", ids[i], err)
		}
	}

	results := make([]domain.ClaimResult, runs)
	errs := make([]error, runs)
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			results[i], errs[i] = store.ClaimRun(ctx, id, "engine-"+id, 60_000)
		}(i, id)
	}
	wg.Wait()

	claimed, winner := 0, ""
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("claim %s: %v", ids[i], errs[i])
		}
		if results[i].Claimed {
			claimed++
			winner = ids[i]
			continue
		}
		if !results[i].Requeue {
			t.Fatalf("loser %s = %+v, want a requeue", ids[i], results[i])
		}
	}
	if claimed != 1 {
		t.Fatalf("claimed = %d, want exactly 1 (namespace limit 1)", claimed)
	}

	if err := store.ReleaseRun(ctx, winner, "engine-"+winner); err != nil {
		t.Fatalf("release: %v", err)
	}
	next := ids[0]
	if next == winner {
		next = ids[1]
	}
	if res, err := store.ClaimRun(ctx, next, "engine-"+next, 60_000); err != nil || !res.Claimed {
		t.Fatalf("post-release claim = (%+v, %v), want claimed", res, err)
	}
}

// Approval rows have no run FK and must be purged with their run.
func TestPostgresRetentionPurgesApprovals(t *testing.T) {
	ctx := context.Background()
	clk := fake.NewClock(time.Date(2026, 6, 14, 10, 0, 0, 0, time.UTC))
	store := openPG(t, clk)

	if _, err := store.CreateRun(ctx, domain.CreateRunInput{NamespaceID: domain.DefaultNamespaceID, ID: "old-done", WorkflowName: "w", App: "a"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := store.CreateApproval(ctx, domain.CreateApprovalInput{NamespaceID: domain.DefaultNamespaceID, ID: "apr-old", RunID: "old-done", Tool: "t", RequestedAt: clk.Now()}); err != nil {
		t.Fatalf("approval: %v", err)
	}
	if _, err := store.CompleteRun(ctx, "old-done", []byte(`"ok"`)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	clk.Advance(48 * time.Hour)

	if n, err := store.DeleteRunsEndedBefore(ctx, clk.Now()); err != nil || n != 1 {
		t.Fatalf("delete = (%d, %v), want 1", n, err)
	}
	if _, err := store.GetApproval(ctx, "apr-old"); !errors.Is(err, domain.ErrApprovalNotFound) {
		t.Fatalf("approval err = %v, want ErrApprovalNotFound (purged with the run)", err)
	}
}

func assertJSONEqual(t *testing.T, want, got json.RawMessage) {
	t.Helper()
	var w, g any
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("unmarshal got %q: %v", string(got), err)
	}
	if !reflect.DeepEqual(w, g) {
		t.Fatalf("json mismatch:\n want %s\n got  %s", string(want), string(got))
	}
}
