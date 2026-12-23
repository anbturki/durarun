package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/anbturki/durarun/domain"
)

// liveLease matches a run holding a lease at the bound time, as activeLeaseCountInNamespace.
const liveLease = `leased_by IS NOT NULL AND lease_expires_at > ?`

// namespaceCountsSQL counts as the limits do: a live lease as a claim does, a schedule as
// PutSchedule's cap. A queued run already claimed counts as concurrent, never twice.
var namespaceCountsSQL = `SELECT
	(SELECT COUNT(*) FROM workflow_run WHERE namespace_id = ? AND status = ? AND NOT (` + liveLease + `)),
	(SELECT COUNT(*) FROM workflow_run WHERE namespace_id = ? AND ` + liveLease + ` AND status NOT IN ` + sqlTerminalStatuses + `),
	(SELECT COUNT(*) FROM workflow_schedule WHERE namespace_id = ?)`

// NamespaceCounts reads what the namespace's run and schedule limits measure at now.
func (s *Store) NamespaceCounts(ctx context.Context, namespaceID string, now time.Time) (domain.NamespaceCounts, error) {
	var c domain.NamespaceCounts
	err := s.queryRow(ctx, namespaceCountsSQL,
		namespaceID, string(domain.RunQueued), s.d.timeArg(now), namespaceID, s.d.timeArg(now), namespaceID,
	).Scan(&c.QueuedRuns, &c.ConcurrentRuns, &c.Schedules)
	if err != nil {
		return domain.NamespaceCounts{}, fmt.Errorf("namespace counts: %w", err)
	}
	return c, nil
}

// queuedRunsUpToSQL counts the namespace's queued runs as namespaceCountsSQL does, stopping
// at the limit, so a full queue costs at most maxQueuedRuns index entries.
var queuedRunsUpToSQL = `SELECT COUNT(*) FROM (SELECT 1 FROM workflow_run
	WHERE namespace_id = ? AND status = ? AND NOT (` + liveLease + `) LIMIT ?) AS queued`

// QueuedRunsFull reports whether the namespace holds its maxQueuedRuns queued runs at now.
// The count is not taken under a lock, so concurrent starts can pass the cap by their number.
func (s *Store) QueuedRunsFull(ctx context.Context, namespaceID string, now time.Time) (bool, error) {
	ns, err := s.Namespace(ctx, namespaceID)
	if errors.Is(err, domain.ErrNamespaceNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	limit := ns.Limits.MaxQueuedRuns
	if limit <= 0 {
		return false, nil
	}
	var queued int
	err = s.queryRow(ctx, queuedRunsUpToSQL, namespaceID, string(domain.RunQueued), s.d.timeArg(now), limit).Scan(&queued)
	if err != nil {
		return false, fmt.Errorf("queued runs: %w", err)
	}
	return queued >= limit, nil
}
