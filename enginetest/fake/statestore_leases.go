package fake

import (
	"context"
	"time"

	"github.com/anbturki/durarun/domain"
)

// ClaimRun applies sqlstore's claim predicate under the store lock, which serializes
// claims the way its per-scope advisory locks do.
func (s *StateStore) ClaimRun(_ context.Context, runID, engineID string, leaseMs int64) (domain.ClaimResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	r, ok := s.runs[runID]
	if !ok {
		return domain.ClaimResult{}, nil
	}
	ours := r.active() && r.free(engineID, now)
	if ours && s.underLimits(r, now) {
		expires := now.Add(time.Duration(leaseMs) * time.Millisecond)
		r.leased, r.run.LeasedBy, r.run.LeaseExpiresAt = true, engineID, &expires
		return domain.ClaimResult{Claimed: true, LeaseExpiresAt: expires}, nil
	}
	return domain.ClaimResult{Requeue: ours}, nil
}

func (r *runRow) free(engineID string, now time.Time) bool {
	lapsed := r.run.LeaseExpiresAt == nil || r.run.LeaseExpiresAt.Before(now)
	return !r.leased || r.run.LeasedBy == engineID || lapsed
}

func (s *StateStore) underLimits(r *runRow, now time.Time) bool {
	nsLimit := s.namespaces[r.run.NamespaceID].ConcurrencyLimit
	var inScope, inNamespace int
	for _, other := range s.runs {
		if other == r || other.run.NamespaceID != r.run.NamespaceID || !other.holdsLiveLease(now) {
			continue
		}
		inNamespace++
		sameScope := other.run.WorkflowName == r.run.WorkflowName && other.run.ConcurrencyKey == r.run.ConcurrencyKey
		if sameScope {
			inScope++
		}
	}
	scopeOK := r.run.ConcurrencyLimit == 0 || inScope < r.run.ConcurrencyLimit
	namespaceOK := nsLimit == 0 || inNamespace < nsLimit
	return scopeOK && namespaceOK
}

func (s *StateStore) RenewRun(_ context.Context, runID, engineID string, leaseMs int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	r, ok := s.runs[runID]
	if !ok || !r.leased || r.run.LeasedBy != engineID || r.run.LeaseExpiresAt == nil || !r.run.LeaseExpiresAt.After(now) {
		return false, nil
	}
	expires := now.Add(time.Duration(leaseMs) * time.Millisecond)
	r.run.LeaseExpiresAt = &expires
	return true, nil
}

func (s *StateStore) ReleaseRun(_ context.Context, runID, engineID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[runID]; ok && r.leased && r.run.LeasedBy == engineID {
		r.leased, r.run.LeasedBy, r.run.LeaseExpiresAt = false, "", nil
	}
	return nil
}

func (s *StateStore) ListStuckRuns(_ context.Context, leaseExpiredBefore time.Time, limit int) ([]domain.RunRef, error) {
	if limit < 0 {
		return nil, wrap("list stuck runs", errNegativeLimit)
	}
	before := pgTime(leaseExpiredBefore)
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*runRow
	for _, r := range s.runs {
		if r.inFlight() && r.stuck(before) {
			rows = append(rows, r)
		}
	}
	sortByStarted(rows)
	var stuck []domain.RunRef
	for _, r := range limitRows(rows, limit) {
		stuck = append(stuck, domain.RunRef{ID: r.run.ID, NamespaceID: r.run.NamespaceID})
	}
	return stuck, nil
}

// stuck: a lease that lapsed before the cutoff, or a running run left with no lease.
func (r *runRow) stuck(before time.Time) bool {
	exp := r.run.LeaseExpiresAt
	if exp != nil {
		return exp.Before(before)
	}
	return r.run.Status == domain.RunRunning
}
