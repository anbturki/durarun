package fake

import (
	"context"
	"time"

	"github.com/anbturki/durarun/domain"
)

func (s *StateStore) EnsureNamespace(_ context.Context, spec domain.NamespaceSpec) (domain.Namespace, error) {
	if err := requireNamespace(spec.ID); err != nil {
		return domain.Namespace{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	ns, exists := s.namespaces[spec.ID]
	if !exists {
		ns = domain.Namespace{ID: spec.ID, Slug: spec.ID, CreatedAt: now}
	}
	if exists && spec.LimitsVersion <= ns.LimitsVersion {
		return copyNamespace(ns), nil
	}
	ns.Limits = spec.Limits
	ns.LimitsVersion = spec.LimitsVersion
	ns.ConcurrencyLimit = spec.Limits.MaxConcurrentRuns
	ns.UpdatedAt = now
	s.namespaces[spec.ID] = ns
	return copyNamespace(ns), nil
}

func (s *StateStore) SuspendNamespaceFor(_ context.Context, namespaceID string, reason domain.SuspendReason, at time.Time) (domain.Namespace, bool, error) {
	if !reason.Valid() {
		return domain.Namespace{}, false, domain.ErrInvalidSuspendReason
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ns, ok := s.namespaces[namespaceID]
	if !ok {
		return domain.Namespace{}, false, domain.ErrNamespaceNotFound
	}
	if ns.SuspendedAt != nil {
		return copyNamespace(ns), false, nil
	}
	suspendedAt := pgTime(at)
	ns.SuspendedAt = &suspendedAt
	ns.SuspendReason = reason
	ns.UpdatedAt = s.now()
	s.namespaces[namespaceID] = ns
	return copyNamespace(ns), true, nil
}

func (s *StateStore) QueuedRunsFull(_ context.Context, namespaceID string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := s.namespaces[namespaceID].Limits.MaxQueuedRuns
	if limit <= 0 {
		return false, nil
	}
	queued := 0
	for _, r := range s.runs {
		if r.run.NamespaceID == namespaceID && r.run.Status == domain.RunQueued && !r.holdsLiveLease(now) {
			queued++
		}
	}
	return queued >= limit, nil
}
