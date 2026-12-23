package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// defaultRunnerStaleTTL is how long a runner endpoint is trusted after its last
// heartbeat. An HTTP runner endpoint re-registers well inside this window and a connected
// runner's gateway touches its row on every socket heartbeat, so a live runner stays
// fresh; one that stopped (a crash, or a ghost left by a prior run pointing at a
// now-dead URL) ages out and is skipped + pruned, instead of poisoning anycast.
// Overridable per Store via WithRunnerStaleTTL (DURARUN_RUNNER_STALE_TTL_MS).
const defaultRunnerStaleTTL = 90 * time.Second

// RegisterWorkflow upserts the definition and replaces its trigger set in one
// transaction. Cron cursors survive a re-registration that leaves a cron
// expression unchanged (preventing a double-fire or skip on every runner
// restart); a new or changed expression takes the registry-computed next time.
func (s *Store) RegisterWorkflow(ctx context.Context, def domain.WorkflowDefinition) error {
	return s.withTx(ctx, func(tx *sql.Tx) error { return s.registerWorkflowIn(ctx, tx, def) })
}

func (s *Store) registerWorkflowIn(ctx context.Context, tx *sql.Tx, def domain.WorkflowDefinition) error {
	if err := requireNamespace(def.NamespaceID); err != nil {
		return err
	}
	now := s.d.timeArg(s.clock.Now())
	flow, err := json.Marshal(def.Flow)
	if err != nil {
		return fmt.Errorf("register workflow: %w", err)
	}
	// A nil manifest stays NULL (jsonArg maps empty bytes to NULL); only a non-empty one is
	// marshaled.
	var steps json.RawMessage
	if len(def.Steps) > 0 {
		if steps, err = json.Marshal(def.Steps); err != nil {
			return fmt.Errorf("register workflow steps: %w", err)
		}
	}
	var tools json.RawMessage
	if len(def.Tools) > 0 {
		if tools, err = json.Marshal(def.Tools); err != nil {
			return fmt.Errorf("register workflow tools: %w", err)
		}
	}
	var agents json.RawMessage
	if len(def.Agents) > 0 {
		if agents, err = json.Marshal(def.Agents); err != nil {
			return fmt.Errorf("register workflow agents: %w", err)
		}
	}
	_, err = tx.ExecContext(ctx, s.d.rebind(
		`INSERT INTO workflow_definition (name, namespace_id, app, max_attempts, backoff, initial_delay_ms, max_delay_ms, flow_control, has_on_failure, registered_at, updated_at, steps, tools, agents)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(namespace_id, app, name) DO UPDATE SET
		   max_attempts = excluded.max_attempts,
		   backoff = excluded.backoff, initial_delay_ms = excluded.initial_delay_ms,
		   max_delay_ms = excluded.max_delay_ms, flow_control = excluded.flow_control,
		   has_on_failure = excluded.has_on_failure, updated_at = excluded.updated_at,
		   steps = excluded.steps, tools = excluded.tools, agents = excluded.agents`),
		def.Name, def.NamespaceID, def.App, def.Retry.MaxAttempts, string(def.Retry.Backoff), def.Retry.InitialDelayMs, def.Retry.MaxDelayMs, s.d.jsonArg(flow), def.OnFailure, now, now, s.d.jsonArg(steps), s.d.jsonArg(tools), s.d.jsonArg(agents),
	)
	if err != nil {
		return fmt.Errorf("register workflow: %w", err)
	}
	return s.replaceTriggers(ctx, tx, def)
}

func (s *Store) GetWorkflow(ctx context.Context, namespaceID, app, name string) (domain.WorkflowDefinition, error) {
	row := s.queryRow(ctx,
		`SELECT `+workflowColumns+` FROM workflow_definition WHERE namespace_id = ? AND app = ? AND name = ?`,
		namespaceID, app, name)
	def, err := scanWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkflowDefinition{}, domain.ErrUnknownWorkflow
	}
	if err != nil {
		return domain.WorkflowDefinition{}, fmt.Errorf("get workflow: %w", err)
	}
	return def, nil
}

func (s *Store) LookupWorkflow(ctx context.Context, namespaceID, preferApp, name string) (domain.WorkflowDefinition, error) {
	row := s.queryRow(ctx,
		`SELECT `+workflowColumns+` FROM workflow_definition WHERE namespace_id = ? AND name = ? AND (app = ? OR NOT (app = ANY(?))) ORDER BY (app = ?) DESC, app LIMIT 1`,
		namespaceID, name, preferApp, s.reservedNames(), preferApp)
	def, err := scanWorkflow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WorkflowDefinition{}, domain.ErrUnknownWorkflow
	}
	if err != nil {
		return domain.WorkflowDefinition{}, fmt.Errorf("lookup workflow: %w", err)
	}
	return def, nil
}

// ListWorkflows returns the namespace's workflows with each one's cron schedules
// attached. GetWorkflow deliberately omits the schedule load: it runs on the
// cron fire path and only ListWorkflows feeds the read-side DTO.
func (s *Store) ListWorkflows(ctx context.Context, namespaceID string) ([]domain.WorkflowDefinition, error) {
	rows, err := s.query(ctx,
		`SELECT `+workflowColumns+` FROM workflow_definition WHERE namespace_id = ? ORDER BY app, name`,
		namespaceID)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	defs, err := collectRows(rows, scanWorkflow)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	triggers, err := s.workflowTriggers(ctx, namespaceID)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now()
	for i := range defs {
		ts := triggers[scheduleKey(defs[i].App, defs[i].Name)]
		defs[i].Triggers = ts
		defs[i].Schedules, err = s.schedulesFromTriggers(ts, defs[i].RegisteredAt, now)
		if err != nil {
			return nil, fmt.Errorf("list workflows schedule health %s/%s: %w", defs[i].App, defs[i].Name, err)
		}
	}
	return defs, nil
}

func scheduleKey(app, name string) string { return app + "\x00" + name }

// workflowTriggers loads every trigger in the namespace, grouped by (app, name), for
// the read-side workflow listing. Both event and cron triggers are returned so the
// listing exposes which event fires a workflow, not just its cron schedule.
func (s *Store) workflowTriggers(ctx context.Context, namespaceID string) (map[string][]domain.Trigger, error) {
	rows, err := s.query(ctx,
		`SELECT workflow_name, app, kind, event_pattern, cel_if, cron_expr, next_fire_at, last_fired_at FROM workflow_trigger
		 WHERE namespace_id = ? ORDER BY workflow_name, id`,
		namespaceID)
	if err != nil {
		return nil, fmt.Errorf("load triggers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string][]domain.Trigger{}
	for rows.Next() {
		var (
			name, app, kind, pattern, celIf, cron string
			next                                  dbTime
			lastFired                             dbTime
		)
		if err := rows.Scan(&name, &app, &kind, &pattern, &celIf, &cron, &next, &lastFired); err != nil {
			return nil, fmt.Errorf("scan trigger: %w", err)
		}
		key := scheduleKey(app, name)
		out[key] = append(out[key], domain.Trigger{
			Kind:         domain.TriggerKind(kind),
			EventPattern: pattern,
			If:           celIf,
			CronExpr:     cron,
			NextFireAt:   next.Time,
			LastFiredAt:  lastFired.ptr(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load triggers: %w", err)
	}
	return out, nil
}

// schedulesFromTriggers maps a workflow's cron triggers into its read-side
// Schedules, deriving IsStale from each one's LastFiredAt (or registeredAt, for a
// trigger that has never fired) against now.
func (s *Store) schedulesFromTriggers(ts []domain.Trigger, registeredAt, now time.Time) ([]domain.Schedule, error) {
	var out []domain.Schedule
	for _, t := range ts {
		if t.Kind != domain.TriggerCron {
			continue
		}
		baseline := registeredAt
		if t.LastFiredAt != nil {
			baseline = *t.LastFiredAt
		}
		stale, err := domain.IsScheduleStale(s.cronParser, t.CronExpr, baseline, now)
		if err != nil {
			return nil, fmt.Errorf("schedule health %q: %w", t.CronExpr, err)
		}
		out = append(out, domain.Schedule{
			Cron: t.CronExpr, NextFireAt: t.NextFireAt, LastFiredAt: t.LastFiredAt, IsStale: stale,
		})
	}
	return out, nil
}

func (s *Store) Register(ctx context.Context, reg domain.RunnerRegistration) error {
	return s.withTx(ctx, func(tx *sql.Tx) error { return s.registerRunnerIn(ctx, tx, reg) })
}

func (s *Store) registerRunnerIn(ctx context.Context, tx *sql.Tx, reg domain.RunnerRegistration) error {
	if err := requireNamespace(reg.NamespaceID); err != nil {
		return err
	}
	runner := reg.RunnerID
	if runner == "" {
		runner = reg.URL
	}
	namespace := reg.NamespaceID
	now := s.clock.Now()
	// The endpoint and its workflow set are written together: a heartbeat that
	// refreshed liveness without refreshing capability (or vice versa) would leave a
	// window where a live runner looks incapable and its runs park for no reason.
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`INSERT INTO runner_endpoint (namespace_id, app, runner_id, url, runtime, language, sdk_name, sdk_version, framework, region,
		   build_id, max_concurrency, key_id, draining_since, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
		 ON CONFLICT(namespace_id, app, runner_id) DO UPDATE SET url = excluded.url, runtime = excluded.runtime, language = excluded.language,
		   sdk_name = excluded.sdk_name, sdk_version = excluded.sdk_version, framework = excluded.framework, region = excluded.region,
		   build_id = excluded.build_id, max_concurrency = excluded.max_concurrency, key_id = excluded.key_id,
		   draining_since = NULL, updated_at = excluded.updated_at`),
		namespace, reg.App, runner, reg.URL, nullString(reg.Runtime), nullString(reg.Language), nullString(reg.SDKName),
		nullString(reg.Version), nullString(reg.Framework), nullString(reg.Region),
		nullString(reg.BuildID), reg.MaxConcurrency, nullString(reg.KeyID), s.d.timeArg(now),
	); err != nil {
		return fmt.Errorf("register runner: %w", err)
	}
	if err := s.replaceRunnerWorkflows(ctx, tx, namespace, reg.App, runner, reg.Workflows); err != nil {
		return err
	}
	// A (re)registration also evicts stale siblings in the same (namespace, app), so a
	// live runner's heartbeat cleans up dead endpoints: a crashed replica, or a ghost
	// from an earlier run. Connected runners are pruned on the same terms as serve
	// runners, because a gateway process that dies takes no eviction with it and only
	// the TTL can tell the difference between its rows and a live peer's.
	if slices.Contains(s.resident.Apps(), reg.App) {
		return nil
	}
	stale := s.d.timeArg(now.Add(-s.runnerStaleTTL))
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM runner_workflow WHERE EXISTS (
		   SELECT 1 FROM runner_endpoint re
		   WHERE re.namespace_id = runner_workflow.namespace_id AND re.app = runner_workflow.app
		     AND re.runner_id = runner_workflow.runner_id
		     AND re.namespace_id = ? AND re.app = ? AND re.updated_at < ? AND NOT (re.url LIKE ANY(?)))`),
		namespace, reg.App, stale, s.residentURLPatterns(),
	); err != nil {
		return fmt.Errorf("prune stale runner workflows: %w", err)
	}
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM runner_endpoint WHERE namespace_id = ? AND app = ? AND updated_at < ? AND NOT (url LIKE ANY(?))`),
		namespace, reg.App, stale, s.residentURLPatterns(),
	); err != nil {
		return fmt.Errorf("prune stale runners: %w", err)
	}
	return nil
}

// replaceRunnerWorkflows swaps this runner's capability set for the declared one, so
// a workflow removed from the runner's code stops routing to it on the next heartbeat.
func (s *Store) replaceRunnerWorkflows(ctx context.Context, tx *sql.Tx, namespace, app, runner string, workflows []string) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM runner_workflow WHERE namespace_id = ? AND app = ? AND runner_id = ?`),
		namespace, app, runner); err != nil {
		return fmt.Errorf("replace runner workflows delete: %w", err)
	}
	for _, name := range workflows {
		if _, err := tx.ExecContext(ctx, s.d.rebind(
			`INSERT INTO runner_workflow (namespace_id, app, runner_id, workflow_name) VALUES (?, ?, ?, ?)
			 ON CONFLICT(namespace_id, app, runner_id, workflow_name) DO NOTHING`),
			namespace, app, runner, name); err != nil {
			return fmt.Errorf("replace runner workflows insert: %w", err)
		}
	}
	return nil
}

// deleteRunnerWorkflowsWhere drops the capability rows of every endpoint the given
// runner_endpoint predicate selects. It must run before the endpoint rows themselves
// are deleted, since it reads them to find the (namespace, app, runner) keys.
const deleteRunnerWorkflowsWhere = `DELETE FROM runner_workflow WHERE EXISTS (
  SELECT 1 FROM runner_endpoint re
  WHERE re.namespace_id = runner_workflow.namespace_id AND re.app = runner_workflow.app
    AND re.runner_id = runner_workflow.runner_id AND re.url `

func (s *Store) DeleteRunner(ctx context.Context, url string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error { return s.deleteRunnerIn(ctx, tx, url) })
}

func (s *Store) deleteRunnerIn(ctx context.Context, tx *sql.Tx, url string) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(deleteRunnerWorkflowsWhere+`= ?)`), url); err != nil {
		return fmt.Errorf("delete runner workflows: %w", err)
	}
	if _, err := tx.ExecContext(ctx, s.d.rebind(`DELETE FROM runner_endpoint WHERE url = ?`), url); err != nil {
		return fmt.Errorf("delete runner: %w", err)
	}
	return nil
}

// DrainRunner marks the endpoint draining: it stays listed and live, and dispatch passes
// it by. A later registration of the same runner clears the mark.
func (s *Store) DrainRunner(ctx context.Context, url string, at time.Time) error {
	_, err := s.exec(ctx,
		`UPDATE runner_endpoint SET draining_since = ? WHERE url = ? AND draining_since IS NULL`,
		s.d.timeArg(at), url,
	)
	if err != nil {
		return fmt.Errorf("drain runner: %w", err)
	}
	return nil
}

// TouchRunner restates that an endpoint is still serving, which is how a connected runner
// stays live without re-sending its whole manifest. A row nobody touches ages past the
// stale TTL and is pruned, so an endpoint outlives the process holding it by at most that
// TTL rather than until something deletes it by hand.
func (s *Store) TouchRunner(ctx context.Context, url string) error {
	_, err := s.exec(ctx,
		`UPDATE runner_endpoint SET updated_at = ? WHERE url = ?`,
		s.d.timeArg(s.clock.Now()), url,
	)
	if err != nil {
		return fmt.Errorf("touch runner: %w", err)
	}
	return nil
}

// DeleteWorkflow removes a workflow's definition and its triggers, so nothing starts it
// again; its runs are kept.
func (s *Store) DeleteWorkflow(ctx context.Context, namespaceID, app, name string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error { return s.deleteWorkflowIn(ctx, tx, namespaceID, app, name) })
}

func (s *Store) deleteWorkflowIn(ctx context.Context, tx *sql.Tx, namespaceID, app, name string) error {
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM workflow_trigger WHERE namespace_id = ? AND app = ? AND workflow_name = ?`), namespaceID, app, name); err != nil {
		return fmt.Errorf("delete workflow triggers: %w", err)
	}
	if _, err := tx.ExecContext(ctx, s.d.rebind(
		`DELETE FROM workflow_definition WHERE namespace_id = ? AND app = ? AND name = ?`), namespaceID, app, name); err != nil {
		return fmt.Errorf("delete workflow: %w", err)
	}
	return nil
}

// capableRunnerFrom is the one predicate behind both capability-aware dispatch and the
// cron liveness gate: a runner in (namespace, app) that registered the workflow AND is
// live. Liveness reads off runner_endpoint's last heartbeat for every endpoint, connected
// or HTTP runner endpoint alike: a connected runner's row is refreshed by its gateway, so a row that
// has gone quiet means the gateway holding that socket is gone.
// Args: namespace, app, workflow, stale cutoff, resident URL patterns, resident apps.
var capableRunnerFrom = `FROM runner_endpoint re
	JOIN runner_workflow rw ON rw.namespace_id = re.namespace_id AND rw.app = re.app AND rw.runner_id = re.runner_id
	WHERE re.namespace_id = ? AND re.app = ? AND rw.workflow_name = ? AND ` + liveRunnerCondition

// liveRunnerFrom is capableRunnerFrom without the workflow. Args: namespace, app, stale
// cutoff, resident URL patterns, resident apps.
var liveRunnerFrom = `FROM runner_endpoint re
	WHERE re.namespace_id = ? AND re.app = ? AND ` + liveRunnerCondition

// A resident runner sends no heartbeat, so it stays live until deleted.
var liveRunnerCondition = `(re.updated_at >= ? OR re.url LIKE ANY(?) OR re.app = ANY(?)) AND re.draining_since IS NULL`

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// residentURLPatterns binds each resident prefix as a LIKE pattern; never NULL, which
// would match nothing.
func (s *Store) residentURLPatterns() []string {
	patterns := []string{}
	for _, prefix := range s.resident.URLPrefixes() {
		patterns = append(patterns, likeEscaper.Replace(prefix)+"%")
	}
	return patterns
}

func (s *Store) residentApps() []string { return append([]string{}, s.resident.Apps()...) }

func (s *Store) residentRunner(e domain.RunnerEndpoint) bool {
	isResidentURL := slices.ContainsFunc(s.resident.URLPrefixes(), func(prefix string) bool { return strings.HasPrefix(e.URL, prefix) })
	return isResidentURL || slices.Contains(s.resident.Apps(), e.App)
}

// capableArgs are capableRunnerFrom's bind values in order.
func (s *Store) capableArgs(namespaceID, app, workflow string) []any {
	return []any{
		namespaceID, app, workflow,
		s.d.timeArg(s.clock.Now().Add(-s.runnerStaleTTL)), s.residentURLPatterns(), s.residentApps(),
	}
}

func (s *Store) ResolveRunner(ctx context.Context, namespaceID, app, workflow, runner string) (domain.ResolvedRunner, error) {
	q := `SELECT re.runner_id, re.url, COALESCE(re.build_id, '') ` + capableRunnerFrom
	args := s.capableArgs(namespaceID, app, workflow)
	if runner == "" {
		q += ` ORDER BY RANDOM() LIMIT 1`
	} else {
		// A pin narrows the same capable set rather than bypassing it: a pinned runner
		// that never registered this workflow is no more able to run it than any other.
		q += ` AND re.runner_id = ?`
		args = append(args, runner)
	}
	var resolved domain.ResolvedRunner
	switch err := s.queryRow(ctx, q, args...).Scan(&resolved.ID, &resolved.URL, &resolved.BuildID); {
	case errors.Is(err, sql.ErrNoRows):
		return domain.ResolvedRunner{}, domain.ErrRunnerNotFound
	case err != nil:
		return domain.ResolvedRunner{}, fmt.Errorf("resolve runner: %w", err)
	default:
		return resolved, nil
	}
}

func (s *Store) HasCapableRunner(ctx context.Context, namespaceID, app, workflow string) (bool, error) {
	var one int
	switch err := s.queryRow(ctx, `SELECT 1 `+capableRunnerFrom+` LIMIT 1`, s.capableArgs(namespaceID, app, workflow)...).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("has capable runner: %w", err)
	default:
		return true, nil
	}
}

func (s *Store) HasLiveRunner(ctx context.Context, namespaceID, app string) (bool, error) {
	var one int
	staleCutoff := s.d.timeArg(s.clock.Now().Add(-s.runnerStaleTTL))
	switch err := s.queryRow(ctx, `SELECT 1 `+liveRunnerFrom+` LIMIT 1`, namespaceID, app, staleCutoff, s.residentURLPatterns(), s.residentApps()).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("has live runner: %w", err)
	default:
		return true, nil
	}
}

// ResolveRunnerURL is a convenience over ResolveRunner for callers that only need
// the invoke URL, not the runner id.
func (s *Store) ResolveRunnerURL(ctx context.Context, namespaceID, app, workflow, runner string) (string, error) {
	r, err := s.ResolveRunner(ctx, namespaceID, app, workflow, runner)
	return r.URL, err
}

// ListRunners returns the registered runners for a namespace, optionally filtered to
// one app (app == "" lists every app's runners). An endpoint past the stale TTL is
// returned with Live=false rather than hidden, so a client can show a runner that
// recently stopped heartbeating.
func (s *Store) ListRunners(ctx context.Context, namespaceID, app string) ([]domain.RunnerEndpoint, error) {
	q := `SELECT runner_id, app, url, runtime, language, sdk_name, sdk_version, framework, region,
	        build_id, max_concurrency, draining_since, key_id, updated_at FROM runner_endpoint WHERE namespace_id = ?`
	args := []any{namespaceID}
	if app != "" {
		q += ` AND app = ?`
		args = append(args, app)
	}
	q += ` ORDER BY app, runner_id`
	rows, err := s.query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("list runners: %w", err)
	}
	cutoff := s.clock.Now().Add(-s.runnerStaleTTL)
	return collectRows(rows, func(sc rowScanner) (domain.RunnerEndpoint, error) {
		var (
			e         domain.RunnerEndpoint
			runtime   sql.NullString
			language  sql.NullString
			sdkName   sql.NullString
			version   sql.NullString
			framework sql.NullString
			region    sql.NullString
			buildID   sql.NullString
			keyID     sql.NullString
			draining  dbTime
			updatedAt dbTime
		)
		if err := sc.Scan(&e.RunnerID, &e.App, &e.URL, &runtime, &language, &sdkName, &version, &framework, &region,
			&buildID, &e.MaxConcurrency, &draining, &keyID, &updatedAt); err != nil {
			return domain.RunnerEndpoint{}, err
		}
		e.Runtime = runtime.String
		e.Language = language.String
		e.SDKName = sdkName.String
		e.Version = version.String
		e.Framework = framework.String
		e.Region = region.String
		e.BuildID = buildID.String
		e.KeyID = keyID.String
		e.DrainingSince = draining.ptr()
		e.UpdatedAt = updatedAt.Time
		e.Live = !updatedAt.Time.Before(cutoff) || s.residentRunner(e)
		return e, nil
	})
}
