package sqlstore

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

type rowScanner interface{ Scan(...any) error }

func collectRows[T any](rows *sql.Rows, scan func(rowScanner) (T, error)) ([]T, error) {
	defer func() { _ = rows.Close() }()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

type dbTime struct {
	Time  time.Time
	Valid bool
}

func (t *dbTime) Scan(v any) error {
	switch x := v.(type) {
	case nil:
		t.Time, t.Valid = time.Time{}, false
		return nil
	case time.Time:
		// pgx returns timestamptz as a time.Local-zoned time.Time; normalize to UTC.
		t.Time, t.Valid = x.UTC(), true
		return nil
	case string:
		return t.parse(x)
	case []byte:
		return t.parse(string(x))
	default:
		return fmt.Errorf("dbTime: unsupported source type %T", v)
	}
}

func (t *dbTime) parse(s string) error {
	if s == "" {
		t.Time, t.Valid = time.Time{}, false
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return err
	}
	t.Time, t.Valid = parsed, true
	return nil
}

func (t dbTime) ptr() *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time
	return &v
}

type dbJSON struct{ Raw json.RawMessage }

func (j *dbJSON) Scan(v any) error {
	switch x := v.(type) {
	case nil:
		j.Raw = nil
	case string:
		j.Raw = json.RawMessage(x)
	case []byte:
		j.Raw = json.RawMessage(append([]byte(nil), x...))
	default:
		return fmt.Errorf("dbJSON: unsupported source type %T", v)
	}
	return nil
}

func nullString(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

func intPtr(ni sql.NullInt64) *int64 {
	if !ni.Valid {
		return nil
	}
	v := ni.Int64
	return &v
}

func floatPtr(nf sql.NullFloat64) *float64 {
	if !nf.Valid {
		return nil
	}
	v := nf.Float64
	return &v
}

// usageArgs unpacks the optional AI metering axes into the column args, leaving any
// unreported axis NULL so it stays out of the metering sums. CacheHit is stored as an
// INTEGER 0/1 (nil when the call did not use the cache) so the = 1 / IS NOT NULL
// rollup is dialect-uniform.
func usageArgs(u *protocol.Usage) (model, tokensIn, tokensOut, cost, latencyMs, cacheHit, cacheRead, cacheWrite any) {
	if u == nil {
		return nil, nil, nil, nil, nil, nil, nil, nil
	}
	return nullString(u.Model), int64PtrArg(u.TokensIn), int64PtrArg(u.TokensOut),
		floatPtrArg(u.Cost), int64PtrArg(u.LatencyMs), boolIntArg(u.CacheHit),
		int64PtrArg(u.CacheReadTokens), int64PtrArg(u.CacheWriteTokens)
}

func int64PtrArg(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func boolIntArg(p *bool) any {
	if p == nil {
		return nil
	}
	if *p {
		return int64(1)
	}
	return int64(0)
}

func floatPtrArg(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

// clampLimit defaults an unset (<=0) page size and caps it, so an unbounded list
// over a growing table is never a footgun. Shared by the event-log and run-log
// listings.
func clampLimit(n, def, max int) int {
	switch {
	case n <= 0:
		return def
	case n > max:
		return max
	default:
		return n
	}
}

func stepErrorJSON(e protocol.StepError) (json.RawMessage, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("marshal step error: %w", err)
	}
	return b, nil
}

func parseStepError(raw json.RawMessage) *protocol.StepError {
	if len(raw) == 0 {
		return nil
	}
	var e protocol.StepError
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil
	}
	return &e
}

func parsePausedBy(raw json.RawMessage) *domain.PausedBy {
	if len(raw) == 0 {
		return nil
	}
	var p domain.PausedBy
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil
	}
	return &p
}

func parseForkSpec(raw json.RawMessage) *domain.ForkSpec {
	if len(raw) == 0 {
		return nil
	}
	var f domain.ForkSpec
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil
	}
	return &f
}

func scanRun(sc rowScanner) (domain.Run, error) { return scanRunRow(sc, false) }

// scanRunLean scans the runColumnsBase projection: the derived step/AI rollups are not
// selected and stay at their zero values (StepCount 0, CurrentStepIndex -1, AITokens/AICost
// nil). For internal callers that never read them.
func scanRunLean(sc rowScanner) (domain.Run, error) { return scanRunRow(sc, true) }

func scanRunRow(sc rowScanner, lean bool) (domain.Run, error) {
	var (
		r           domain.Run
		input       dbJSON
		result      dbJSON
		errJSON     dbJSON
		pausedBy    dbJSON
		currentStep sql.NullString
		startedAt   dbTime
		endedAt     dbTime
		durationMs  sql.NullInt64
		leasedBy    sql.NullString
		leaseExp    dbTime
		parentRun   sql.NullString
		parentStep  sql.NullString
		parentAtt   sql.NullInt64
		executedBy  sql.NullString
		startBuild  sql.NullString
		lastBuild   sql.NullString
		awaitingRnr dbTime
		runAfter    dbTime
		sourceRun   sql.NullString
		sourceEvent sql.NullString
		traceID     sql.NullString
		rootSpanID  sql.NullString
		linkTrace   sql.NullString
		replayOf    sql.NullString
		session     sql.NullString
		forkSpec    dbJSON
		stepCount   sql.NullInt64
		curStepIx   sql.NullInt64
		aiTokens    sql.NullInt64
		aiCost      sql.NullFloat64
	)
	dest := []any{
		&r.ID, &r.WorkflowName, &r.NamespaceID, &r.App, &r.Status, &input, &result, &errJSON, &pausedBy,
		&r.ErrorCount, &r.Attempt, &currentStep, &startedAt, &endedAt,
		&durationMs, &leasedBy, &leaseExp, &parentRun, &parentStep, &parentAtt, &r.Depth, &r.Runner, &executedBy, &awaitingRnr,
		&r.ConcurrencyKey, &r.ConcurrencyLimit, &r.SingletonKey, &r.OnFailure, &sourceRun, &r.EventName, &sourceEvent, &r.TriggerKind,
		&traceID, &rootSpanID, &linkTrace, &replayOf, &session, &forkSpec, &startBuild, &lastBuild, &runAfter, &r.FailedPasses,
	}
	if !lean {
		dest = append(dest, &stepCount, &curStepIx, &aiTokens, &aiCost)
	}
	if err := sc.Scan(dest...); err != nil {
		return domain.Run{}, err
	}
	r.Input = input.Raw
	r.Result = result.Raw
	r.Error = parseStepError(errJSON.Raw)
	r.PausedBy = parsePausedBy(pausedBy.Raw)
	r.CurrentStepName = currentStep.String
	r.StepCount = int(stepCount.Int64)
	r.CurrentStepIndex = -1
	if curStepIx.Valid {
		r.CurrentStepIndex = int(curStepIx.Int64)
	}
	r.ParentRunID = parentRun.String
	r.ParentStep = parentStep.String
	r.ParentAttempt = int(parentAtt.Int64)
	r.ExecutedBy = executedBy.String
	r.StartedBuildID = startBuild.String
	r.BuildID = lastBuild.String
	r.AwaitingRunnerSince = awaitingRnr.ptr()
	r.RunAfter = runAfter.ptr()
	r.StartedAt = startedAt.Time
	r.EndedAt = endedAt.ptr()
	r.DurationMs = intPtr(durationMs)
	r.LeasedBy = leasedBy.String
	r.LeaseExpiresAt = leaseExp.ptr()
	r.SourceRunID = sourceRun.String
	r.ReplayOf = replayOf.String
	r.Fork = parseForkSpec(forkSpec.Raw)
	r.Session = session.String
	r.SourceEventID = sourceEvent.String
	r.TraceID = traceID.String
	r.RootSpanID = rootSpanID.String
	r.LinkTraceparent = linkTrace.String
	r.AITokens = intPtr(aiTokens)
	r.AICost = floatPtr(aiCost)
	return r, nil
}

// runColumnsBase is the stored run row with no derived rollups. Internal callers that
// don't surface the step/AI aggregates read this projection to skip the four
// correlated subqueries below, which under load are the engine's largest single share
// of Postgres time (GetRun runs several times per invoke cycle).
const runColumnsBase = `id, workflow_name, namespace_id, app, status, input, result, error, paused_by, error_count, attempt, current_step_name, started_at, ended_at, duration_ms, leased_by, lease_expires_at, parent_run_id, parent_step, parent_attempt, depth, runner, executed_by, awaiting_runner_since, concurrency_key, concurrency_limit, singleton_key, on_failure, source_run_id, event_name, source_event_id, trigger_kind, trace_id, root_span_id, link_traceparent, replay_of, session, fork_spec, started_build_id, build_id, run_after, failed_passes`

// runColumns adds the derived rollups for the read/DTO/MCP surface. The four subqueries
// must stay in this order to match scanRunRow's non-lean Scan destinations.
var runColumns = runColumnsBase + `,
	(SELECT COUNT(DISTINCT step_index) FROM workflow_step WHERE run_id = workflow_run.id) AS step_count,
	(SELECT step_index FROM workflow_step WHERE run_id = workflow_run.id AND name = workflow_run.current_step_name LIMIT 1) AS current_step_index,
	(SELECT ` + tokenSumExpr("") + ` FROM workflow_step WHERE run_id = workflow_run.id AND (ai_tokens_in IS NOT NULL OR ai_tokens_out IS NOT NULL OR ai_cache_read_tokens IS NOT NULL OR ai_cache_write_tokens IS NOT NULL)) AS ai_tokens,
	(SELECT SUM(ai_cost) FROM workflow_step WHERE run_id = workflow_run.id) AS ai_cost`

func scanStep(sc rowScanner) (domain.Step, error) {
	var (
		s          domain.Step
		input      dbJSON
		output     dbJSON
		errJSON    dbJSON
		aiMeta     dbJSON
		runAfter   dbTime
		eventName  sql.NullString
		childRun   sql.NullString
		startedAt  dbTime
		endedAt    dbTime
		durationMs sql.NullInt64
		buildID    sql.NullString
		kind       sql.NullString
		status     string
	)
	err := sc.Scan(
		&s.ID, &s.RunID, &s.Name, &s.Index, &s.Attempt, &status,
		&input, &output, &errJSON, &aiMeta, &runAfter, &eventName, &childRun, &startedAt, &endedAt, &durationMs, &buildID, &kind,
	)
	if err != nil {
		return domain.Step{}, err
	}
	s.Status = domain.StepStatus(status)
	s.Input = input.Raw
	s.Output = output.Raw
	s.Error = parseStepError(errJSON.Raw)
	s.AI = aiMeta.Raw
	s.EventName = eventName.String
	s.ChildRunID = childRun.String
	s.RunAfter = runAfter.ptr()
	s.StartedAt = startedAt.ptr()
	s.EndedAt = endedAt.ptr()
	s.DurationMs = intPtr(durationMs)
	s.BuildID = buildID.String
	s.Kind = domain.StepKind(kind.String)
	return s, nil
}

const stepColumns = `id, run_id, name, step_index, attempt, status, input, output, error, ai, run_after, event_name, child_run_id, started_at, ended_at, duration_ms, build_id, kind`

func scanEvent(sc rowScanner) (domain.EventRecord, error) {
	var (
		e          domain.EventRecord
		source     string
		data       dbJSON
		receivedAt dbTime
		triggered  dbJSON
	)
	if err := sc.Scan(&e.ID, &e.Name, &e.NamespaceID, &e.App, &e.Runner, &source, &data, &receivedAt, &e.Woke, &triggered); err != nil {
		return domain.EventRecord{}, err
	}
	// Read back as stored, not validated: a row whose source is outside the current set must
	// still list. Writes validate.
	e.Source = domain.EventSource(source)
	e.Data = data.Raw
	e.ReceivedAt = receivedAt.Time
	if len(triggered.Raw) > 0 {
		if err := json.Unmarshal(triggered.Raw, &e.Triggered); err != nil {
			return domain.EventRecord{}, fmt.Errorf("scan event triggered: %w", err)
		}
	}
	return e, nil
}

const eventColumns = `id, name, namespace_id, app, runner, source, data, received_at, woke, triggered`

const controlActionColumns = `id, namespace_id, action, run_id, new_run_id, actor, detail, created_at`

func scanControlAction(sc rowScanner) (domain.ControlAction, error) {
	var (
		a         domain.ControlAction
		action    string
		detail    dbJSON
		createdAt dbTime
	)
	if err := sc.Scan(&a.ID, &a.NamespaceID, &action, &a.RunID, &a.NewRunID, &a.Actor, &detail, &createdAt); err != nil {
		return domain.ControlAction{}, err
	}
	a.Action = domain.ControlActionKind(action)
	a.Detail = detail.Raw
	a.CreatedAt = createdAt.Time
	return a, nil
}

// approvalColumns joins the parked run so the inbox reads Workflow/App in one query.
const approvalColumns = `a.id, a.namespace_id, a.run_id, a.step_name, a.tool, a.args, a.risk, a.policy, a.summary, a.context, a.escalates_to, a.allow, a.status, a.requested_at, a.expires_at, a.on_timeout, a.decided_at, a.decided_by, a.decided_via, a.decision, a.reason, a.response, a.edited_args, a.raised_by, r.workflow_name, r.app`

func scanApproval(sc rowScanner) (domain.Approval, error) {
	var (
		a           domain.Approval
		risk        string
		status      string
		decidedVia  string
		onTimeout   string
		decision    sql.NullString
		raisedBy    sql.NullString
		args        dbJSON
		allow       dbJSON
		response    dbJSON
		editedArgs  dbJSON
		requestedAt dbTime
		expiresAt   dbTime
		decidedAt   dbTime
		workflow    sql.NullString
		app         sql.NullString
	)
	if err := sc.Scan(&a.ID, &a.NamespaceID, &a.RunID, &a.StepName, &a.Tool, &args, &risk, &a.Policy,
		&a.Summary, &a.Context, &a.EscalatesTo, &allow, &status, &requestedAt, &expiresAt, &onTimeout, &decidedAt,
		&a.DecidedBy, &decidedVia, &decision, &a.Reason, &response, &editedArgs, &raisedBy, &workflow, &app); err != nil {
		return domain.Approval{}, err
	}
	allowed, err := decodeAllow(allow.Raw)
	if err != nil {
		return domain.Approval{}, err
	}
	a.Args = args.Raw
	a.Allow = allowed
	a.Response = response.Raw
	a.EditedArgs = editedArgs.Raw
	a.Risk = domain.ApprovalRisk(risk)
	a.Status = domain.ApprovalStatus(status)
	a.DecidedVia = domain.DecidedVia(decidedVia)
	a.Decision = domain.HitlDecision(decision.String)
	// A NULL column stays the empty value: unknown, which a reader must not render as
	// either origin.
	a.RaisedBy = domain.ApprovalRaisedBy(raisedBy.String)
	a.RequestedAt = requestedAt.Time
	a.ExpiresAt = expiresAt.ptr()
	a.OnTimeout = domain.OnTimeout(onTimeout)
	a.DecidedAt = decidedAt.ptr()
	a.Workflow = workflow.String
	a.App = app.String
	return a, nil
}

// decodeAllow reads the stored verb list. A NULL column and an empty list are the same
// fact - no narrowing - so both come back nil rather than one of them meaning "nothing
// is permitted", which would park a run nobody could ever release.
func decodeAllow(raw json.RawMessage) ([]domain.HitlDecision, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var out []domain.HitlDecision
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("scan approval allow: %w", err)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

const workflowColumns = `name, namespace_id, app, max_attempts, backoff, flow_control, has_on_failure, registered_at, updated_at, steps, tools, agents`

const appColumns = `namespace_id, name, created_at, updated_at`

func scanApp(sc rowScanner) (domain.App, error) {
	var (
		a         domain.App
		createdAt dbTime
		updatedAt dbTime
	)
	if err := sc.Scan(&a.NamespaceID, &a.Name, &createdAt, &updatedAt); err != nil {
		return domain.App{}, err
	}
	a.CreatedAt = createdAt.Time
	a.UpdatedAt = updatedAt.Time
	return a, nil
}

const namespaceColumns = `id, slug, suspended_at, suspend_reason, concurrency_limit, limits, limits_version, created_at, updated_at`

func scanNamespace(sc rowScanner) (domain.Namespace, error) {
	var (
		o             domain.Namespace
		suspendedAt   dbTime
		suspendReason sql.NullString
		limits        []byte
		createdAt     dbTime
		updatedAt     dbTime
	)
	if err := sc.Scan(&o.ID, &o.Slug, &suspendedAt, &suspendReason, &o.ConcurrencyLimit, &limits, &o.LimitsVersion, &createdAt, &updatedAt); err != nil {
		return domain.Namespace{}, err
	}
	stored, err := decodeNamespaceLimits(limits)
	if err != nil {
		return domain.Namespace{}, err
	}
	o.Limits = stored
	o.SuspendReason = domain.SuspendReason(suspendReason.String)
	o.SuspendedAt = suspendedAt.ptr()
	o.CreatedAt = createdAt.Time
	o.UpdatedAt = updatedAt.Time
	return o, nil
}

const webhookSourceColumns = `id, namespace_id, name, app, token, event_name, target_app, signing_scheme, secret_enc, enabled, dedupe_key, dedupe_period_ms, created_at, updated_at`

func scanWebhookSource(sc rowScanner) (domain.WebhookSource, error) {
	var (
		r              domain.WebhookSource
		name           sql.NullString
		scheme         string
		dedupePeriodMs int64
		createdAt      dbTime
		updatedAt      dbTime
	)
	if err := sc.Scan(&r.ID, &r.NamespaceID, &name, &r.App, &r.Token, &r.EventName, &r.TargetApp,
		&scheme, &r.SecretEnc, &r.Enabled, &r.DedupeKey, &dedupePeriodMs, &createdAt, &updatedAt); err != nil {
		return domain.WebhookSource{}, err
	}
	r.Name = name.String
	r.Scheme = domain.SigningScheme(scheme)
	r.DedupePeriod = time.Duration(dedupePeriodMs) * time.Millisecond
	r.CreatedAt = createdAt.Time
	r.UpdatedAt = updatedAt.Time
	return r, nil
}

const webhookEndpointColumns = `id, namespace_id, name, app, url, signing_scheme, secret_enc, event_kinds, enabled, created_at, updated_at, previous_secret_enc, previous_secret_expires_at, disabled_reason, failing_since, throttle_delay_ms, throttled_until, throttle_changed_at`

func scanWebhookEndpoint(sc rowScanner) (domain.WebhookEndpoint, error) {
	var (
		e              domain.WebhookEndpoint
		name           sql.NullString
		scheme         string
		kinds          dbJSON
		createdAt      dbTime
		updatedAt      dbTime
		previousExpiry dbTime
		disabledReason string
		failingSince   dbTime
		throttleMs     int64
		throttleUntil  dbTime
		throttleChange dbTime
	)
	if err := sc.Scan(&e.ID, &e.NamespaceID, &name, &e.App, &e.URL, &scheme, &e.SecretEnc,
		&kinds, &e.Enabled, &createdAt, &updatedAt, &e.PreviousSecretEnc, &previousExpiry, &disabledReason, &failingSince,
		&throttleMs, &throttleUntil, &throttleChange); err != nil {
		return domain.WebhookEndpoint{}, err
	}
	e.Throttle = domain.WebhookThrottle{
		Delay: time.Duration(throttleMs) * time.Millisecond, Until: throttleUntil.ptr(), ChangedAt: throttleChange.ptr(),
	}
	e.Name = name.String
	e.Scheme = domain.SigningScheme(scheme)
	e.PreviousSecretExpiresAt = previousExpiry.ptr()
	e.DisabledReason = domain.WebhookDisabledReason(disabledReason)
	e.FailingSince = failingSince.ptr()
	if len(kinds.Raw) > 0 {
		if err := json.Unmarshal(kinds.Raw, &e.EventTypes); err != nil {
			return domain.WebhookEndpoint{}, fmt.Errorf("scan event_kinds: %w", err)
		}
	}
	e.CreatedAt = createdAt.Time
	e.UpdatedAt = updatedAt.Time
	return e, nil
}

const webhookDeliveryColumns = `id, namespace_id, app, endpoint_id, url, event_kind, source_run_id, payload, status, attempts, max_attempts, next_attempt_at, lease_owner, lease_expires_at, created_at, updated_at, event_id`

func scanWebhookDelivery(sc rowScanner) (domain.WebhookDelivery, error) {
	var (
		d         domain.WebhookDelivery
		eventKind string
		payload   dbJSON
		status    string
		nextAt    dbTime
		leaseExp  dbTime
		createdAt dbTime
		updatedAt dbTime
	)
	if err := sc.Scan(&d.ID, &d.NamespaceID, &d.App, &d.EndpointID, &d.URL, &eventKind, &d.SourceRunID,
		&payload, &status, &d.Attempts, &d.MaxAttempts, &nextAt, &d.LeaseOwner, &leaseExp,
		&createdAt, &updatedAt, &d.EventID); err != nil {
		return domain.WebhookDelivery{}, err
	}
	d.EventType = domain.WebhookEventType(eventKind)
	d.Payload = payload.Raw
	d.Status = domain.DeliveryStatus(status)
	d.NextAttemptAt = nextAt.ptr()
	d.LeaseExpiresAt = leaseExp.ptr()
	d.CreatedAt = createdAt.Time
	d.UpdatedAt = updatedAt.Time
	return d, nil
}

// scanWebhookDeliveryListRow scans a delivery plus the trailing last_status_code column
// the list query appends (the latest attempt's HTTP code), so a row can show its last
// response without a per-row attempt fetch.
func scanWebhookDeliveryListRow(sc rowScanner) (domain.WebhookDelivery, error) {
	var (
		d         domain.WebhookDelivery
		eventKind string
		payload   dbJSON
		status    string
		nextAt    dbTime
		leaseExp  dbTime
		createdAt dbTime
		updatedAt dbTime
		lastCode  sql.NullInt64
	)
	if err := sc.Scan(&d.ID, &d.NamespaceID, &d.App, &d.EndpointID, &d.URL, &eventKind, &d.SourceRunID,
		&payload, &status, &d.Attempts, &d.MaxAttempts, &nextAt, &d.LeaseOwner, &leaseExp,
		&createdAt, &updatedAt, &d.EventID, &lastCode); err != nil {
		return domain.WebhookDelivery{}, err
	}
	d.EventType = domain.WebhookEventType(eventKind)
	d.Payload = payload.Raw
	d.Status = domain.DeliveryStatus(status)
	d.NextAttemptAt = nextAt.ptr()
	d.LeaseExpiresAt = leaseExp.ptr()
	d.CreatedAt = createdAt.Time
	d.UpdatedAt = updatedAt.Time
	d.LastStatusCode = int(lastCode.Int64)
	return d, nil
}

const webhookAttemptColumns = `id, delivery_id, namespace_id, attempt, outcome, status_code, response_snippet, error, duration_ms, request_headers, response_headers, created_at`

func scanWebhookAttempt(sc rowScanner) (domain.WebhookDeliveryAttempt, error) {
	var (
		a         domain.WebhookDeliveryAttempt
		outcome   string
		reqHdrs   dbJSON
		respHdrs  dbJSON
		createdAt dbTime
	)
	if err := sc.Scan(&a.ID, &a.DeliveryID, &a.NamespaceID, &a.Attempt, &outcome,
		&a.StatusCode, &a.ResponseSnippet, &a.Error, &a.DurationMs, &reqHdrs, &respHdrs, &createdAt); err != nil {
		return domain.WebhookDeliveryAttempt{}, err
	}
	a.Outcome = domain.AttemptOutcome(outcome)
	a.RequestHeaders = headerMap(reqHdrs.Raw)
	a.ResponseHeaders = headerMap(respHdrs.Raw)
	a.CreatedAt = createdAt.Time
	return a, nil
}

// headerMap decodes a stored header JSON object, returning nil for an empty or
// malformed value so callers see "no headers" rather than a bogus map.
func headerMap(raw json.RawMessage) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	m := map[string]string{}
	if err := json.Unmarshal(raw, &m); err != nil || len(m) == 0 {
		return nil
	}
	return m
}

// The full column set carries the raw request_body for a single-delivery fetch; the list
// variant omits it so a page never hauls every stored body over the wire.
const webhookSourceDeliveryColumns = `id, namespace_id, source_id, app, event_name, status, failure_reason, run_id, event_id, request_body, request_headers, body_size, attempts, created_at, updated_at`

const webhookSourceDeliveryListColumns = `id, namespace_id, source_id, app, event_name, status, failure_reason, run_id, event_id, request_headers, body_size, attempts, created_at, updated_at`

func scanWebhookSourceDelivery(sc rowScanner) (domain.WebhookSourceDelivery, error) {
	var (
		d          domain.WebhookSourceDelivery
		status     string
		reason     string
		reqHeaders dbJSON
		createdAt  dbTime
		updatedAt  dbTime
	)
	if err := sc.Scan(&d.ID, &d.NamespaceID, &d.SourceID, &d.App, &d.EventName, &status, &reason,
		&d.RunID, &d.EventID, &d.RequestBody, &reqHeaders, &d.BodySize, &d.Attempts, &createdAt, &updatedAt); err != nil {
		return domain.WebhookSourceDelivery{}, err
	}
	d.Status = domain.WebhookSourceDeliveryStatus(status)
	d.FailureReason = domain.WebhookVerifyReason(reason)
	d.RequestHeaders = headerMap(reqHeaders.Raw)
	d.CreatedAt = createdAt.Time
	d.UpdatedAt = updatedAt.Time
	return d, nil
}

func scanWebhookSourceDeliveryListRow(sc rowScanner) (domain.WebhookSourceDelivery, error) {
	var (
		d          domain.WebhookSourceDelivery
		status     string
		reason     string
		reqHeaders dbJSON
		createdAt  dbTime
		updatedAt  dbTime
	)
	if err := sc.Scan(&d.ID, &d.NamespaceID, &d.SourceID, &d.App, &d.EventName, &status, &reason,
		&d.RunID, &d.EventID, &reqHeaders, &d.BodySize, &d.Attempts, &createdAt, &updatedAt); err != nil {
		return domain.WebhookSourceDelivery{}, err
	}
	d.Status = domain.WebhookSourceDeliveryStatus(status)
	d.FailureReason = domain.WebhookVerifyReason(reason)
	d.RequestHeaders = headerMap(reqHeaders.Raw)
	d.CreatedAt = createdAt.Time
	d.UpdatedAt = updatedAt.Time
	return d, nil
}

const webhookSourceDeliveryAttemptColumns = `id, delivery_id, namespace_id, attempt, trigger_kind, actor, status, failure_reason, run_id, event_id, created_at`

func scanWebhookSourceDeliveryAttempt(sc rowScanner) (domain.WebhookSourceDeliveryAttempt, error) {
	var (
		a         domain.WebhookSourceDeliveryAttempt
		trigger   string
		status    string
		reason    string
		createdAt dbTime
	)
	if err := sc.Scan(&a.ID, &a.DeliveryID, &a.NamespaceID, &a.Attempt, &trigger, &a.Actor,
		&status, &reason, &a.RunID, &a.EventID, &createdAt); err != nil {
		return domain.WebhookSourceDeliveryAttempt{}, err
	}
	a.Trigger = domain.WebhookSourceDeliveryTrigger(trigger)
	a.Status = domain.WebhookSourceDeliveryStatus(status)
	a.FailureReason = domain.WebhookVerifyReason(reason)
	a.CreatedAt = createdAt.Time
	return a, nil
}

// The full column set carries the stored payload for a single-delivery fetch; the list
// variant omits it so a page never hauls every consumed record over the wire.

func scanWorkflow(sc rowScanner) (domain.WorkflowDefinition, error) {
	var (
		def          domain.WorkflowDefinition
		maxAttempts  int
		backoff      string
		flow         dbJSON
		registeredAt dbTime
		updatedAt    dbTime
		steps        dbJSON
		tools        dbJSON
		agents       dbJSON
	)
	if err := sc.Scan(&def.Name, &def.NamespaceID, &def.App, &maxAttempts, &backoff, &flow, &def.OnFailure, &registeredAt, &updatedAt, &steps, &tools, &agents); err != nil {
		return domain.WorkflowDefinition{}, err
	}
	def.Retry = domain.RetryPolicy{MaxAttempts: maxAttempts, Backoff: domain.BackoffStrategy(backoff)}
	if len(flow.Raw) > 0 {
		if err := json.Unmarshal(flow.Raw, &def.Flow); err != nil {
			return domain.WorkflowDefinition{}, fmt.Errorf("scan flow_control: %w", err)
		}
	}
	if len(steps.Raw) > 0 {
		if err := json.Unmarshal(steps.Raw, &def.Steps); err != nil {
			return domain.WorkflowDefinition{}, fmt.Errorf("scan steps: %w", err)
		}
	}
	if len(tools.Raw) > 0 {
		if err := json.Unmarshal(tools.Raw, &def.Tools); err != nil {
			return domain.WorkflowDefinition{}, fmt.Errorf("scan tools: %w", err)
		}
	}
	if len(agents.Raw) > 0 {
		if err := json.Unmarshal(agents.Raw, &def.Agents); err != nil {
			return domain.WorkflowDefinition{}, fmt.Errorf("scan agents: %w", err)
		}
	}
	def.RegisteredAt = registeredAt.Time
	def.UpdatedAt = updatedAt.Time
	return def, nil
}
