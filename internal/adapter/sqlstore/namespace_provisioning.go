package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// namespaceLimitsRow is NamespaceLimits as the namespace.limits column holds it.
type namespaceLimitsRow struct {
	MaxStepsPerRun    int `json:"maxStepsPerRun"`
	MaxConcurrentRuns int `json:"maxConcurrentRuns"`
	MaxQueuedRuns     int `json:"maxQueuedRuns"`
	MaxSchedules      int `json:"maxSchedules"`
	// MinScheduleIntervalMs is absent from a namespace pushed before the limit: zero reads
	// as the default.
	MinScheduleIntervalMs int64 `json:"minScheduleIntervalMs"`
	MaxConnections        int   `json:"maxConnections"`
	MaxStepOutputBytes    int   `json:"maxStepOutputBytes"`
	MaxRunStateBytes      int   `json:"maxRunStateBytes"`
	MaxEventPayloadBytes  int   `json:"maxEventPayloadBytes"`
	MaxEventsPerSend      int   `json:"maxEventsPerSend"`
	MaxRunDurationMs      int64 `json:"maxRunDurationMs"`
	MaxSleepMs            int64 `json:"maxSleepMs"`
	RetentionMs           int64 `json:"retentionMs"`
	TransitionLookbackMs  int64 `json:"transitionLookbackMs"`
}

func encodeNamespaceLimits(l domain.NamespaceLimits) ([]byte, error) {
	return json.Marshal(namespaceLimitsRow{
		MaxStepsPerRun: l.MaxStepsPerRun, MaxConcurrentRuns: l.MaxConcurrentRuns, MaxQueuedRuns: l.MaxQueuedRuns,
		MaxSchedules: l.MaxSchedules, MaxConnections: l.MaxConnections, MaxStepOutputBytes: l.MaxStepOutputBytes,
		MaxRunStateBytes: l.MaxRunStateBytes, MaxEventPayloadBytes: l.MaxEventPayloadBytes, MaxEventsPerSend: l.MaxEventsPerSend,
		MinScheduleIntervalMs: l.MinScheduleInterval.Milliseconds(),
		MaxRunDurationMs:      l.MaxRunDuration.Milliseconds(), MaxSleepMs: l.MaxSleep.Milliseconds(), RetentionMs: l.Retention.Milliseconds(),
		TransitionLookbackMs: l.TransitionLookback.Milliseconds(),
	})
}

// decodeNamespaceLimits reads the column; NULL (a namespace never provisioned) is no limits.
func decodeNamespaceLimits(raw []byte) (domain.NamespaceLimits, error) {
	if len(raw) == 0 {
		return domain.NamespaceLimits{}, nil
	}
	var row namespaceLimitsRow
	if err := json.Unmarshal(raw, &row); err != nil {
		return domain.NamespaceLimits{}, fmt.Errorf("namespace limits: %w", err)
	}
	return domain.NamespaceLimits{
		MaxStepsPerRun: row.MaxStepsPerRun, MaxConcurrentRuns: row.MaxConcurrentRuns, MaxQueuedRuns: row.MaxQueuedRuns,
		MaxSchedules: row.MaxSchedules, MaxConnections: row.MaxConnections, MaxStepOutputBytes: row.MaxStepOutputBytes,
		MaxRunStateBytes: row.MaxRunStateBytes, MaxEventPayloadBytes: row.MaxEventPayloadBytes, MaxEventsPerSend: row.MaxEventsPerSend,
		MinScheduleInterval: time.Duration(row.MinScheduleIntervalMs) * time.Millisecond,
		MaxRunDuration:      time.Duration(row.MaxRunDurationMs) * time.Millisecond,
		MaxSleep:            time.Duration(row.MaxSleepMs) * time.Millisecond,
		Retention:           time.Duration(row.RetentionMs) * time.Millisecond,
		TransitionLookback:  time.Duration(row.TransitionLookbackMs) * time.Millisecond,
	}, nil
}

// EnsureNamespace creates the namespace or applies spec when its limits version is newer;
// the WHERE on the conflict update makes an older or replayed version a no-op.
func (s *Store) EnsureNamespace(ctx context.Context, spec domain.NamespaceSpec) (domain.Namespace, error) {
	if err := requireNamespace(spec.ID); err != nil {
		return domain.Namespace{}, err
	}
	limits, err := encodeNamespaceLimits(spec.Limits)
	if err != nil {
		return domain.Namespace{}, fmt.Errorf("ensure namespace: %w", err)
	}
	now := s.d.timeArg(s.clock.Now())
	ns, err := scanNamespace(s.queryRow(ctx,
		`INSERT INTO namespace (id, slug, concurrency_limit, limits, limits_version, created_at, updated_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (id) DO UPDATE SET concurrency_limit = excluded.concurrency_limit, limits = excluded.limits,
		   limits_version = excluded.limits_version, updated_at = excluded.updated_at
		 WHERE namespace.limits_version < excluded.limits_version
		 RETURNING `+namespaceColumns,
		spec.ID, spec.ID, spec.Limits.MaxConcurrentRuns, s.d.jsonArg(limits), spec.LimitsVersion, now, now))
	if errors.Is(err, sql.ErrNoRows) {
		return s.Namespace(ctx, spec.ID)
	}
	if err != nil {
		return domain.Namespace{}, fmt.Errorf("ensure namespace: %w", err)
	}
	return ns, nil
}

// SuspendNamespaceFor is compare-and-set: it suspends only a live namespace, and answers
// the namespace as it stands either way.
func (s *Store) SuspendNamespaceFor(ctx context.Context, namespaceID string, reason domain.SuspendReason, at time.Time) (domain.Namespace, bool, error) {
	if !reason.Valid() {
		return domain.Namespace{}, false, domain.ErrInvalidSuspendReason
	}
	ns, err := scanNamespace(s.queryRow(ctx,
		`UPDATE namespace SET suspended_at = ?, suspend_reason = ?, updated_at = ?
		 WHERE id = ? AND suspended_at IS NULL RETURNING `+namespaceColumns,
		s.d.timeArg(at), string(reason), s.d.timeArg(s.clock.Now()), namespaceID))
	if err == nil {
		return ns, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Namespace{}, false, fmt.Errorf("suspend namespace: %w", err)
	}
	ns, err = s.Namespace(ctx, namespaceID)
	return ns, false, err
}

// Namespace reads one namespace; a missing one is domain.ErrNamespaceNotFound.
func (s *Store) Namespace(ctx context.Context, namespaceID string) (domain.Namespace, error) {
	ns, err := scanNamespace(s.queryRow(ctx, `SELECT `+namespaceColumns+` FROM namespace WHERE id = ?`, namespaceID))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Namespace{}, domain.ErrNamespaceNotFound
	}
	if err != nil {
		return domain.Namespace{}, fmt.Errorf("read namespace: %w", err)
	}
	return ns, nil
}
