package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/tracing"
)

var (
	sqlTerminalStatuses = `('` +
		string(domain.RunSucceeded) + `','` +
		string(domain.RunFailed) + `','` +
		string(domain.RunCancelled) + `')`

	sqlRunNotTerminal = `status NOT IN ` + sqlTerminalStatuses

	// sqlSuspendedStatuses renders domain.SuspendedStatuses as a SQL IN-list, so the
	// active guard and the Go IsSuspended check share one source for the set.
	sqlSuspendedStatuses = sqlStatusList(domain.SuspendedStatuses)

	sqlRunActive = sqlRunNotTerminal + ` AND status NOT IN ` + sqlSuspendedStatuses

	// sqlInFlightRunStatuses renders domain.InFlightStatuses as a SQL IN-list for the pause
	// guard.
	sqlInFlightRunStatuses = sqlStatusList(domain.InFlightStatuses)

	// activeLeaseCountInScope counts runs currently holding a live lease in the
	// same (namespace_id, workflow_name, concurrency_key) scope as the target
	// workflow_run row (a held lease == an occupied concurrency slot). Correlated
	// on the outer workflow_run row; the namespace_id correlation stops one namespace's runs
	// from consuming another namespace's concurrency slots. Takes one bind arg: now (for
	// the lease-expiry comparison).
	activeLeaseCountInScope = `(SELECT COUNT(*) FROM workflow_run c
	  WHERE c.id <> workflow_run.id
	    AND c.namespace_id = workflow_run.namespace_id
	    AND c.workflow_name = workflow_run.workflow_name
	    AND c.concurrency_key = workflow_run.concurrency_key
	    AND c.leased_by IS NOT NULL AND c.lease_expires_at > ?
	    AND c.status NOT IN ` + sqlTerminalStatuses + `)`

	// activeLeaseCountInNamespace counts runs holding a live lease anywhere in the
	// same namespace as the target row - the per-namespace ceiling that layers above
	// activeLeaseCountInScope. Correlated on the outer workflow_run row; one bind: now.
	activeLeaseCountInNamespace = `(SELECT COUNT(*) FROM workflow_run c
	  WHERE c.id <> workflow_run.id
	    AND c.namespace_id = workflow_run.namespace_id
	    AND c.leased_by IS NOT NULL AND c.lease_expires_at > ?
	    AND c.status NOT IN ` + sqlTerminalStatuses + `)`

	// namespaceConcurrencyLimit reads the target row's namespace cap live (0 = unlimited,
	// the default). COALESCE keeps a run whose namespace row is somehow absent claimable.
	namespaceConcurrencyLimit = `COALESCE((SELECT n.concurrency_limit FROM namespace n WHERE n.id = workflow_run.namespace_id), 0)`
)

// sqlStatusList renders a status set as a SQL IN-list literal, e.g.
// ('paused','needs_attention'). The statuses are engine-controlled constants
// (never user input), so plain single-quoting is safe.
func sqlStatusList[T ~string](ss []T) string {
	q := make([]string, len(ss))
	for i, s := range ss {
		q[i] = "'" + string(s) + "'"
	}
	return "(" + strings.Join(q, ",") + ")"
}

const runInsertSQL = `INSERT INTO workflow_run
	   (id, workflow_name, namespace_id, app, status, input, started_at, parent_run_id, parent_step, parent_attempt, depth, runner, concurrency_key, concurrency_limit, singleton_key, on_failure, source_run_id, event_name, source_event_id, trigger_kind, trace_id, root_span_id, link_traceparent, replay_of, session, fork_spec, expires_at, run_after)
	 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

// forkSpecJSON marshals a run's fork override for the fork_spec column (NULL for an
// ordinary run). The shape is a small fixed struct, so Marshal cannot fail in practice.
func forkSpecJSON(f *domain.ForkSpec) json.RawMessage {
	if f == nil {
		return nil
	}
	b, err := json.Marshal(f)
	if err != nil {
		return nil
	}
	return b
}

// runDefaults fills the fields every creation path shares. Only the cron sweeper
// sets a kind; every other path (events, children, replay, retry-from-step) is an
// event-shaped trigger. Each run anchors its own trace, so the ids default here;
// the event-link traceparent stays caller-set (only an event trigger has one).
func runDefaults(in domain.CreateRunInput) domain.CreateRunInput {
	if in.TriggerKind == "" {
		in.TriggerKind = domain.TriggerEvent
	}
	if in.TraceID == "" {
		in.TraceID = tracing.NewTraceID()
	}
	if in.RootSpanID == "" {
		in.RootSpanID = tracing.NewSpanID()
	}
	// A run with no supplied session (and no parent to inherit from) is the root of
	// its own conversation: its id is the session id, so every run has exactly one.
	if in.Session == "" {
		in.Session = in.ID
	}
	return in
}

func (s *Store) runInsertArgs(in domain.CreateRunInput, now time.Time) []any {
	return []any{
		in.ID, in.WorkflowName, in.NamespaceID, in.App, string(domain.RunQueued), s.d.jsonArg(in.Input), s.d.timeArg(now),
		nullString(in.ParentRunID), nullString(in.ParentStep), in.ParentAttempt, in.Depth, in.Runner,
		in.ConcurrencyKey, in.ConcurrencyLimit, in.SingletonKey, in.OnFailure, in.SourceRunID, in.EventName, nullString(in.SourceEventID), string(in.TriggerKind),
		nullString(in.TraceID), nullString(in.RootSpanID), nullString(in.LinkTraceparent), in.ReplayOf,
		nullString(in.Session), s.d.jsonArg(forkSpecJSON(in.Fork)), s.d.timePtrArg(in.ExpiresAt), s.d.timePtrArg(in.RunAfter),
	}
}

const runTagInsertSQL = `INSERT INTO run_tag (run_id, namespace_id, key, value) VALUES (?, ?, ?, ?)`

// insertRunTagsTx writes a run's tags in the same transaction as the run, so a run is
// never enqueued with a half-written tag set. The map's keys are unique, so the
// (run_id, key) primary key never conflicts within one call.
func (s *Store) insertRunTagsTx(ctx context.Context, tx *sql.Tx, runID, namespaceID string, tags map[string]string) error {
	for key, value := range tags {
		if _, err := tx.ExecContext(ctx, s.d.rebind(runTagInsertSQL), runID, namespaceID, key, value); err != nil {
			return fmt.Errorf("insert run tag: %w", err)
		}
	}
	return nil
}

func (s *Store) CreateRun(ctx context.Context, in domain.CreateRunInput) (domain.Run, error) {
	if err := requireNamespace(in.NamespaceID); err != nil {
		return domain.Run{}, err
	}
	now := s.clock.Now()
	in = runDefaults(in)
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(runInsertSQL), s.runInsertArgs(in, now)...); err != nil {
			return fmt.Errorf("create run: %w", err)
		}
		if err := s.insertRunTagsTx(ctx, tx, in.ID, in.NamespaceID, in.Tags); err != nil {
			return err
		}
		return s.countUsageTx(ctx, tx, in.NamespaceID, domain.UsageMeterRuns, now)
	})
	if err != nil {
		return domain.Run{}, err
	}
	return s.GetRunLean(ctx, in.ID)
}

// CreateRunWithSteps creates a run and seeds its carried-over completed steps in
// one transaction, so a retry-from-step fork is never enqueued half-seeded. The
// seeded steps are what the next invoke memoizes, so durable replay skips them.
func (s *Store) CreateRunWithSteps(ctx context.Context, in domain.CreateRunInput, seeded []domain.SeededStep) (domain.Run, error) {
	if err := requireNamespace(in.NamespaceID); err != nil {
		return domain.Run{}, err
	}
	now := s.clock.Now()
	in = runDefaults(in)
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(runInsertSQL), s.runInsertArgs(in, now)...); err != nil {
			return fmt.Errorf("create run: %w", err)
		}
		if err := s.insertRunTagsTx(ctx, tx, in.ID, in.NamespaceID, in.Tags); err != nil {
			return err
		}
		for _, st := range seeded {
			if err := s.seedStepTx(ctx, tx, in.ID, st); err != nil {
				return err
			}
		}
		return s.countUsageTx(ctx, tx, in.NamespaceID, domain.UsageMeterRuns, now)
	})
	if err != nil {
		return domain.Run{}, err
	}
	return s.GetRunLean(ctx, in.ID)
}

// seedStepTx inserts a carried-over step into a forked run as its first attempt.
// Duration is computed here, not via the dialect's started/ended SQL, because an
// INSERT...VALUES cannot reference the started_at column it is also setting.
func (s *Store) seedStepTx(ctx context.Context, tx *sql.Tx, runID string, st domain.SeededStep) error {
	id := fmt.Sprintf("%s:%s:%d", runID, st.Name, 1)
	var dur *int64
	if st.StartedAt != nil && st.EndedAt != nil {
		ms := st.EndedAt.Sub(*st.StartedAt).Milliseconds()
		dur = &ms
	}
	_, err := tx.ExecContext(ctx, s.d.rebind(
		`INSERT INTO workflow_step (id, run_id, name, step_index, attempt, status, kind, input, output, started_at, ended_at, duration_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		id, runID, st.Name, st.Index, 1, string(st.Status), nullString(string(st.Kind)),
		s.d.jsonArg(st.Input), s.d.jsonArg(st.Output),
		s.d.timePtrArg(st.StartedAt), s.d.timePtrArg(st.EndedAt), dur,
	)
	if err != nil {
		return fmt.Errorf("seed step: %w", err)
	}
	return nil
}

func (s *Store) UpdateRunStatus(ctx context.Context, runID string, status domain.RunStatus) error {
	// sqlRunActive excludes the suspended states: a suspended run (paused, or
	// needs_attention) must not be overwritten by an in-flight cycle's progress
	// write. Only an explicit resume transition moves it back to active. A paused
	// run keeps the write as the status it holds under the pause, so a pass that
	// parks it after the pause landed resumes it to waiting.
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var (
			attempt     int
			currentStep sql.NullString
		)
		err := tx.QueryRowContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET status = ? WHERE id = ? AND `+sqlRunActive+
				` RETURNING attempt, current_step_name`),
			string(status), runID).Scan(&attempt, &currentStep)
		if errors.Is(err, sql.ErrNoRows) {
			return s.holdUnderPauseTx(ctx, tx, runID, status)
		}
		if err != nil {
			return fmt.Errorf("update run status: %w", err)
		}
		return s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{
			Status: string(status), CurrentStepName: currentStep.String, Attempt: attempt,
		})
	})
}

// holdUnderPauseTx records status as what a paused run holds, with no frame; a terminal,
// parked or missing run is left alone.
func (s *Store) holdUnderPauseTx(ctx context.Context, tx *sql.Tx, runID string, status domain.RunStatus) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`UPDATE workflow_run SET paused_from = ? WHERE id = ? AND status = ?`),
		string(status), runID, string(domain.RunPaused),
	); err != nil {
		return fmt.Errorf("update run status under pause: %w", err)
	}
	return nil
}

func (s *Store) SetRunBuild(ctx context.Context, runID, buildID string) error {
	if _, err := s.exec(ctx,
		`UPDATE workflow_run SET build_id = ?, started_build_id = COALESCE(started_build_id, ?) WHERE id = ?`,
		buildID, buildID, runID); err != nil {
		return fmt.Errorf("set run build: %w", err)
	}
	return nil
}

func (s *Store) SetRunExecutedBy(ctx context.Context, runID, runnerID string) error {
	if _, err := s.exec(ctx, `UPDATE workflow_run SET executed_by = ? WHERE id = ?`, runnerID, runID); err != nil {
		return fmt.Errorf("set run executed_by: %w", err)
	}
	return nil
}

// MarkAwaitingRunner stamps now on the run's first pass with no capable runner and
// returns the stamp, so a later pass measures its wait from when the wait actually
// began rather than from the pass that observed it. The write is guarded on the
// column being NULL, so concurrent passes agree on one instant.
//
// A run deleted between the orchestrator reading it and stamping it returns an error
// rather than a stamp. That is the wanted outcome: the scheduler logs the error and
// drops the run, where reporting a wait instead would re-queue a row that no longer
// exists on every retry delay, forever.
func (s *Store) MarkAwaitingRunner(ctx context.Context, runID string, now time.Time) (time.Time, error) {
	var since time.Time
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run SET awaiting_runner_since = ? WHERE id = ? AND awaiting_runner_since IS NULL`),
			s.d.timeArg(now), runID); err != nil {
			return fmt.Errorf("mark awaiting runner: %w", err)
		}
		var stamped dbTime
		if err := tx.QueryRowContext(ctx, s.d.rebind(
			`SELECT awaiting_runner_since FROM workflow_run WHERE id = ?`), runID).Scan(&stamped); err != nil {
			return fmt.Errorf("read awaiting runner: %w", err)
		}
		// The UPDATE above matches nothing when a stamp is already present, so it takes
		// no row lock, so a concurrent ClearAwaitingRunner can commit before this read
		// and leave it NULL. Falling back to now bounds the wait from this pass; the
		// zero time would read as a two-thousand-year wait and terminally fail a run
		// that had in fact just dispatched.
		since = now
		if stamped.Valid {
			since = stamped.Time
		}
		return nil
	})
	return since, err
}

func (s *Store) ClearAwaitingRunner(ctx context.Context, runID string) error {
	if _, err := s.exec(ctx, `UPDATE workflow_run SET awaiting_runner_since = NULL WHERE id = ?`, runID); err != nil {
		return fmt.Errorf("clear awaiting runner: %w", err)
	}
	return nil
}

func (s *Store) CompleteRun(ctx context.Context, runID string, result []byte) (bool, error) {
	now := s.clock.Now()
	var applied bool
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, s.d.rebind(
			`UPDATE workflow_run
			 SET status = ?, result = ?, ended_at = ?,
			     duration_ms = `+s.d.durationMs+`
			 WHERE id = ? AND `+sqlRunNotTerminal),
			string(domain.RunSucceeded), s.d.jsonArg(result), s.d.timeArg(now), s.d.timeArg(now), runID,
		)
		if err != nil {
			return fmt.Errorf("complete run: %w", err)
		}
		applied, err = affectedTerminalTx(ctx, tx, s.d.rebind, res, runID, "complete run")
		if err != nil || !applied {
			return err
		}
		return s.appendRunStatusTx(ctx, tx, runID, domain.RunStatusPayload{Status: string(domain.RunSucceeded)})
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}

func (s *Store) RecordFailedPass(ctx context.Context, runID string, retryAt time.Time) error {
	res, err := s.exec(ctx,
		`UPDATE workflow_run SET attempt = attempt + 1, failed_passes = failed_passes + 1, run_after = ?
		 WHERE id = ? AND `+sqlRunNotTerminal, s.d.timeArg(retryAt), runID)
	if err != nil {
		return fmt.Errorf("record failed pass: %w", err)
	}
	return s.terminalResult(ctx, res, runID, "record failed pass")
}

func (s *Store) ClearFailedPasses(ctx context.Context, runID string) error {
	if _, err := s.exec(ctx, `UPDATE workflow_run SET failed_passes = 0 WHERE id = ?`, runID); err != nil {
		return fmt.Errorf("clear failed passes: %w", err)
	}
	return nil
}

func (s *Store) GetRun(ctx context.Context, runID string) (domain.Run, error) {
	row := s.queryRow(ctx, `SELECT `+runColumns+` FROM workflow_run WHERE id = ?`, runID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Run{}, domain.ErrRunNotFound
	}
	if err != nil {
		return domain.Run{}, fmt.Errorf("get run: %w", err)
	}
	tags, err := s.tagsForRun(ctx, runID)
	if err != nil {
		return domain.Run{}, fmt.Errorf("get run tags: %w", err)
	}
	r.Tags = tags
	return r, nil
}

// tagsForRun reads one run's tags into a key->value map (nil when the run has none).
func (s *Store) tagsForRun(ctx context.Context, runID string) (map[string]string, error) {
	rows, err := s.query(ctx, `SELECT key, value FROM run_tag WHERE run_id = ?`, runID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out map[string]string
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[key] = value
	}
	return out, rows.Err()
}

// tagsForRuns batch-loads tags for a page of runs in one query, keyed back by run id,
// so the listing enriches every row's tags without an N+1 per-run read.
func (s *Store) tagsForRuns(ctx context.Context, runIDs []string) (map[string]map[string]string, error) {
	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(runIDs)), ", ")
	args := make([]any, len(runIDs))
	for i, id := range runIDs {
		args[i] = id
	}
	rows, err := s.query(ctx, `SELECT run_id, key, value FROM run_tag WHERE run_id IN (`+placeholders+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]map[string]string)
	for rows.Next() {
		var runID, key, value string
		if err := rows.Scan(&runID, &key, &value); err != nil {
			return nil, err
		}
		if out[runID] == nil {
			out[runID] = make(map[string]string)
		}
		out[runID][key] = value
	}
	return out, rows.Err()
}

// attachTags enriches a page of runs with their tags in one batch read.
func (s *Store) attachTags(ctx context.Context, runs []domain.Run) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]string, len(runs))
	for i := range runs {
		ids[i] = runs[i].ID
	}
	byRun, err := s.tagsForRuns(ctx, ids)
	if err != nil {
		return err
	}
	for i := range runs {
		if tags := byRun[runs[i].ID]; len(tags) > 0 {
			runs[i].Tags = tags
		}
	}
	return nil
}

// GetRunLean returns the run without the step/AI rollups (runColumnsBase), for
// internal callers that only read the stored fields. It skips the four correlated
// subqueries GetRun runs, which are the largest single share of Postgres time under load.
func (s *Store) GetRunLean(ctx context.Context, runID string) (domain.Run, error) {
	row := s.queryRow(ctx, `SELECT `+runColumnsBase+` FROM workflow_run WHERE id = ?`, runID)
	r, err := scanRunLean(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Run{}, domain.ErrRunNotFound
	}
	if err != nil {
		return domain.Run{}, fmt.Errorf("get run: %w", err)
	}
	return r, nil
}

// runSortExpr maps a sort key to its ORDER BY / keyset expression. duration is
// coalesced so NULL (a still-running run) sorts as a real, comparable value and
// keyset paging never trips over it.
func runSortExpr(sort domain.RunSortKey) string {
	switch sort {
	case domain.RunSortWorkflow:
		return "workflow_name"
	case domain.RunSortStatus:
		return "status"
	case domain.RunSortApp:
		return "app"
	case domain.RunSortDuration:
		return "COALESCE(duration_ms, -1)"
	default:
		return "started_at"
	}
}

// cursorArg binds a cursor's sort value with the type the sort column expects.
func (s *Store) cursorArg(sort domain.RunSortKey, value string) (any, error) {
	if sort == domain.RunSortDuration {
		return strconv.ParseInt(value, 10, 64)
	}
	return value, nil
}

// runListConds builds the shared WHERE fragment for the run listing so the page
// query and the status breakdown stay in lockstep. Each lifecycle status filters
// exactly (running is running, never waiting); the "active" alias selects the
// in-flight set (domain.InFlightStatuses) for callers that want them grouped.
func (s *Store) runListConds(opts domain.ListRunsOptions) ([]string, []any) {
	conds := []string{"namespace_id = ?"}
	args := []any{opts.NamespaceID}
	if opts.App != "" {
		conds = append(conds, "app = ?")
		args = append(args, opts.App)
	}
	if opts.WorkflowName != "" {
		conds = append(conds, "workflow_name = ?")
		args = append(args, opts.WorkflowName)
	}
	if opts.ExcludeReservedApps {
		conds = append(conds, "NOT (app = ANY(?))")
		args = append(args, s.reservedNames())
	}
	switch opts.Status {
	case "", domain.RunStatusAllFilter:
	case domain.RunStatusActiveFilter:
		placeholders := make([]string, len(domain.InFlightStatuses))
		for i, st := range domain.InFlightStatuses {
			placeholders[i] = "?"
			args = append(args, string(st))
		}
		conds = append(conds, "status IN ("+strings.Join(placeholders, ", ")+")")
	default:
		conds = append(conds, "status = ?")
		args = append(args, string(opts.Status))
	}
	if opts.TriggerKind != "" {
		conds = append(conds, "trigger_kind = ?")
		args = append(args, string(opts.TriggerKind))
	}
	if opts.EventID != "" {
		conds = append(conds, "source_event_id = ?")
		args = append(args, opts.EventID)
	}
	if opts.Session != "" {
		conds = append(conds, "session = ?")
		args = append(args, opts.Session)
	}
	if opts.ReplayOf != "" {
		conds = append(conds, "replay_of = ?")
		args = append(args, opts.ReplayOf)
	}
	if opts.BuildID != "" {
		conds = append(conds, "build_id = ?")
		args = append(args, opts.BuildID)
	}
	if opts.ParentRunID != "" {
		conds = append(conds, "parent_run_id = ?")
		args = append(args, opts.ParentRunID)
	}
	if opts.Search != "" {
		like := "%" + opts.Search + "%"
		matchers := []string{"id LIKE ?", "workflow_name LIKE ?", "app LIKE ?"}
		args = append(args, like, like, like)
		if opts.SearchPayload {
			for _, col := range []string{"input", "result", "error"} {
				matchers = append(matchers, s.d.payloadMatch(col))
				args = append(args, like)
			}
		}
		conds = append(conds, "("+strings.Join(matchers, " OR ")+")")
	}
	// Each requested tag becomes an EXISTS on run_tag (AND across keys), served by the
	// run_tag_lookup index (namespace_id, key, value, run_id) so the filter seeks
	// rather than scans. cond and its args are appended together, so the map's
	// non-deterministic iteration order keeps them paired.
	for key, value := range opts.Tags {
		conds = append(conds, "EXISTS (SELECT 1 FROM run_tag t WHERE t.run_id = workflow_run.id AND t.namespace_id = ? AND t.key = ? AND t.value = ?)")
		args = append(args, opts.NamespaceID, key, value)
	}
	if !opts.Since.IsZero() {
		conds = append(conds, "started_at >= ?")
		args = append(args, s.d.timeArg(opts.Since))
	}
	if !opts.Snapshot.IsZero() {
		conds = append(conds, "started_at <= ?")
		args = append(args, s.d.timeArg(opts.Snapshot))
	}
	return conds, args
}

// runOrderKey is the listing's total order: the sort column, then started_at to break
// its ties by recency, then id to break those. Every part shares one direction, which
// is what lets the keyset seek express itself as a single row-value comparison.
// On the default sort the column already is started_at, so it is not repeated.
func runOrderKey(sort domain.RunSortKey) []string {
	if sort.IsDefault() {
		return []string{"started_at", "id"}
	}
	return []string{runSortExpr(sort), "started_at", "id"}
}

func runOrderClause(opts domain.ListRunsOptions) string {
	dir := " ASC"
	if opts.Desc {
		dir = " DESC"
	}
	key := runOrderKey(opts.Sort)
	return " ORDER BY " + strings.Join(key, dir+", ") + dir
}

// runKeysetSeek renders the cursor as a SQL row-value comparison over the whole order
// key, e.g. (status, started_at, id) < (?, ?, ?). Postgres turns that into an index
// seek on a matching multi-column index; the equivalent OR-form
// (status < ? OR (status = ? AND ...)) can only ever be a filter, which walks the
// namespace from the top of the index on every page.
func (s *Store) runKeysetSeek(opts domain.ListRunsOptions) (string, []any, error) {
	cmp := " > "
	if opts.Desc {
		cmp = " < "
	}
	key := runOrderKey(opts.Sort)
	args := make([]any, 0, len(key))
	if !opts.Sort.IsDefault() {
		val, err := s.cursorArg(opts.Sort, opts.CursorValue)
		if err != nil {
			return "", nil, err
		}
		args = append(args, val)
	}
	args = append(args, s.d.timeArg(opts.CursorStarted), opts.CursorID)

	placeholders := strings.TrimSuffix(strings.Repeat("?, ", len(key)), ", ")
	return "(" + strings.Join(key, ", ") + ")" + cmp + "(" + placeholders + ")", args, nil
}

func (s *Store) ListRuns(ctx context.Context, opts domain.ListRunsOptions) ([]domain.Run, error) {
	conds, args := s.runListConds(opts)
	if opts.CursorID != "" {
		cond, cursorArgs, err := s.runKeysetSeek(opts)
		if err != nil {
			return nil, fmt.Errorf("list runs: invalid cursor: %w", err)
		}
		conds = append(conds, cond)
		args = append(args, cursorArgs...)
	}
	query := `SELECT ` + runColumns + ` FROM workflow_run` + whereClause(conds) + runOrderClause(opts)
	if opts.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, opts.Limit)
	}

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	out, err := collectRows(rows, scanRun)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	if err := s.attachTags(ctx, out); err != nil {
		return nil, fmt.Errorf("list runs tags: %w", err)
	}
	return out, nil
}

// RunListSnapshot returns the freeze bound for a first-page run listing: the newest
// started_at currently in the filtered scope. Drawing the bound from the rows themselves
// rather than a process-clock read means the page's `started_at <= snapshot` filter can
// never exclude an already-committed row whose started_at was written by a faster-clocked
// ingesting node (cross-node wall-clock skew), while still freezing the walk so later
// pages stay consistent under concurrent ingest. An empty scope has no page to freeze, so
// it falls back to the store clock only to yield a usable (non-zero) instant.
func (s *Store) RunListSnapshot(ctx context.Context, opts domain.ListRunsOptions) (time.Time, error) {
	opts.Snapshot = time.Time{} // the bound is what we are computing; never self-limit
	conds, args := s.runListConds(opts)
	row := s.queryRow(ctx, `SELECT MAX(started_at) FROM workflow_run`+whereClause(conds), args...)
	var t dbTime
	if err := row.Scan(&t); err != nil {
		return time.Time{}, fmt.Errorf("run list snapshot: %w", err)
	}
	if !t.Valid {
		return s.clock.Now().UTC(), nil
	}
	return t.Time, nil
}

func (s *Store) RunStatusCounts(ctx context.Context, opts domain.ListRunsOptions) (map[domain.RunStatus]int, error) {
	opts.Status = "" // the breakdown spans every status regardless of the list filter
	conds, args := s.runListConds(opts)
	rows, err := s.query(ctx, `SELECT status, COUNT(*) FROM workflow_run`+whereClause(conds)+` GROUP BY status`, args...)
	if err != nil {
		return nil, fmt.Errorf("run status counts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[domain.RunStatus]int)
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, fmt.Errorf("run status counts: %w", err)
		}
		out[domain.RunStatus(status)] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("run status counts: %w", err)
	}
	return out, nil
}

// maxSeriesRows caps the (bucket, status) rows a single time-series query returns.
// A fine bucket over an unbounded window could otherwise yield one row per run; the
// cap keeps the most recent rows (any chart needs far fewer) and bounds the response.
const maxSeriesRows = 5000

// RunTimeSeries buckets runs by started_at into fixed-width windows and returns,
// per (bucket, status), the run count plus duration totals, ordered oldest-first.
// It shares runListConds with the listing so the namespace/app/since filter stays
// identical; the status filter is cleared so the breakdown spans every status.
// bucketSecs is the window width in seconds (floored at 1).
func (s *Store) RunTimeSeries(ctx context.Context, opts domain.ListRunsOptions, bucketSecs int) ([]domain.RunSeriesPoint, error) {
	if bucketSecs < 1 {
		bucketSecs = 1
	}
	opts.Status = ""
	conds, condArgs := s.runListConds(opts)
	// The bucket width binds first: bucketEpoch's two ? sit in the SELECT, ahead of
	// the WHERE conditions, so positional rebind numbers them before condArgs; the
	// row cap binds last (the trailing LIMIT ?).
	args := append([]any{bucketSecs, bucketSecs}, condArgs...)
	args = append(args, maxSeriesRows)
	// DESC + LIMIT keeps the most recent rows under the cap; the result is reversed
	// back to oldest-first below so callers always see ascending buckets.
	query := `SELECT ` + s.d.bucketEpoch + ` AS bucket, status, COUNT(*), SUM(duration_ms), MAX(duration_ms)` +
		` FROM workflow_run` + whereClause(conds) + ` GROUP BY bucket, status ORDER BY bucket DESC LIMIT ?`
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("run time series: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.RunSeriesPoint
	for rows.Next() {
		var (
			p            domain.RunSeriesPoint
			status       string
			sumMs, maxMs sql.NullInt64
		)
		if err := rows.Scan(&p.BucketUnix, &status, &p.Count, &sumMs, &maxMs); err != nil {
			return nil, fmt.Errorf("run time series: %w", err)
		}
		p.Status = domain.RunStatus(status)
		p.SumMs, p.MaxMs = sumMs.Int64, maxMs.Int64
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("run time series: %w", err)
	}
	if err := s.attachBucketPercentiles(ctx, opts, bucketSecs, out); err != nil {
		return nil, err
	}
	reverse(out)
	return out, nil
}

// Latency percentiles reported by the run time-series (and, over one all-time
// bucket, the run stats). They match Postgres percentile_cont: continuous, with
// linear interpolation between adjacent durations.
const (
	percentileP50 = 0.50
	percentileP95 = 0.95
)

// bucketPct is one bucket's rounded latency percentiles (whole milliseconds).
type bucketPct struct {
	p50 int64
	p95 int64
}

// attachBucketPercentiles computes each bucket's p50/p95 over its terminal runs and
// stamps the pair onto every slot of that bucket, since percentiles cannot be folded
// from the per-status aggregates the main query returns (see RunSeriesPoint).
func (s *Store) attachBucketPercentiles(ctx context.Context, opts domain.ListRunsOptions, bucketSecs int, points []domain.RunSeriesPoint) error {
	if len(points) == 0 {
		return nil
	}
	pcts, err := s.runBucketPercentiles(ctx, opts, bucketSecs)
	if err != nil {
		return err
	}
	for i := range points {
		pc, ok := pcts[points[i].BucketUnix]
		if !ok {
			continue
		}
		p50, p95 := pc.p50, pc.p95
		points[i].P50Ms, points[i].P95Ms = &p50, &p95
	}
	return nil
}

// runBucketPercentiles returns each bucket's latency percentiles over its terminal
// runs (the only rows carrying a duration), sharing the time-series filter and bucket
// key.
func (s *Store) runBucketPercentiles(ctx context.Context, opts domain.ListRunsOptions, bucketSecs int) (map[int64]bucketPct, error) {
	if bucketSecs < 1 {
		bucketSecs = 1
	}
	opts.Status = ""
	conds, condArgs := s.runListConds(opts)
	conds = append(conds, "status IN "+sqlTerminalStatuses, "duration_ms IS NOT NULL")
	// bucketEpoch's two ? bind ahead of the WHERE conditions, matching RunTimeSeries.
	args := append([]any{bucketSecs, bucketSecs}, condArgs...)
	query := `SELECT ` + s.d.bucketEpoch + ` AS bucket,` +
		` percentile_cont(` + pctLiteral(percentileP50) + `) WITHIN GROUP (ORDER BY duration_ms::double precision),` +
		` percentile_cont(` + pctLiteral(percentileP95) + `) WITHIN GROUP (ORDER BY duration_ms::double precision)` +
		` FROM workflow_run` + whereClause(conds) + ` GROUP BY bucket`
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("run bucket percentiles: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[int64]bucketPct{}
	for rows.Next() {
		var bucket int64
		var p50, p95 sql.NullFloat64
		if err := rows.Scan(&bucket, &p50, &p95); err != nil {
			return nil, fmt.Errorf("run bucket percentiles: %w", err)
		}
		out[bucket] = bucketPct{p50: roundMs(p50.Float64), p95: roundMs(p95.Float64)}
	}
	return out, rows.Err()
}

func roundMs(f float64) int64 { return int64(math.Round(f)) }

// pctLiteral renders a percentile fraction as a SQL numeric literal. The fractions
// are engine constants (never user input), so inlining them keeps the percentile
// bind order identical to RunTimeSeries.
func pctLiteral(fraction float64) string {
	return strconv.FormatFloat(fraction, 'g', -1, 64)
}

// reverse flips s in place (RunTimeSeries fetches newest-first under the row cap
// but returns oldest-first).
func reverse(s []domain.RunSeriesPoint) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

func (s *Store) ListIncompleteRuns(ctx context.Context) ([]domain.Run, error) {
	rows, err := s.query(ctx,
		`SELECT `+runColumns+` FROM workflow_run WHERE status IN (?, ?, ?) ORDER BY started_at ASC`,
		string(domain.RunQueued), string(domain.RunRunning), string(domain.RunWaiting),
	)
	if err != nil {
		return nil, fmt.Errorf("list incomplete runs: %w", err)
	}
	out, err := collectRows(rows, scanRun)
	if err != nil {
		return nil, fmt.Errorf("list incomplete runs: %w", err)
	}
	return out, nil
}

type rowQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func runExists(ctx context.Context, q rowQueryer, rebind func(string) string, runID string) (bool, error) {
	var x int
	switch err := q.QueryRowContext(ctx, rebind(`SELECT 1 FROM workflow_run WHERE id = ?`), runID).Scan(&x); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	default:
		return true, nil
	}
}

// affectedTerminalTx reports whether a terminal status write inside tx actually
// transitioned the run (so the caller appends a timeline frame only then). Zero
// rows is ErrRunNotFound when the run is gone, otherwise a swallowed no-op (a
// concurrent transition won). It uses tx, not s.db, so the existence probe shares
// the transaction's connection.
func affectedTerminalTx(ctx context.Context, tx *sql.Tx, rebind func(string) string, res sql.Result, runID, op string) (bool, error) {
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("%s rows: %w", op, err)
	}
	if n > 0 {
		return true, nil
	}
	exists, err := runExists(ctx, tx, rebind, runID)
	if err != nil {
		return false, fmt.Errorf("%s lookup: %w", op, err)
	}
	if !exists {
		return false, domain.ErrRunNotFound
	}
	return false, nil
}

// Zero rows affected is not an error if the run exists: a concurrent transition won.
func (s *Store) terminalResult(ctx context.Context, res sql.Result, runID, op string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s rows: %w", op, err)
	}
	if n > 0 {
		return nil
	}
	exists, err := runExists(ctx, s.db, s.d.rebind, runID)
	if err != nil {
		return fmt.Errorf("%s lookup: %w", op, err)
	}
	if !exists {
		return domain.ErrRunNotFound
	}
	return nil
}

func affectedOrNotFound(res sql.Result, err error, op string) error {
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%s rows: %w", op, err)
	}
	if n == 0 {
		return domain.ErrRunNotFound
	}
	return nil
}

func whereClause(conds []string) string {
	if len(conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conds, " AND ")
}

// RunExpiresAt is the latest instant the run may start, nil when it has none.
func (s *Store) RunExpiresAt(ctx context.Context, runID string) (*time.Time, error) {
	var expires dbTime
	if err := s.queryRow(ctx, `SELECT expires_at FROM workflow_run WHERE id = ?`, runID).Scan(&expires); err != nil {
		return nil, fmt.Errorf("run expiry: %w", err)
	}
	return expires.ptr(), nil
}
