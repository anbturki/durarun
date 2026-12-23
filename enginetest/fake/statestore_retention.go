package fake

import (
	"context"
	"slices"
	"time"

	"github.com/anbturki/durarun/domain"
)

// deleteRun removes a run and what cascades from it: steps, timeline and tags (on the
// row). Approvals carry no foreign key, so callers delete those explicitly.
func (s *StateStore) deleteRun(id string) {
	delete(s.runs, id)
	for sid, st := range s.steps {
		if st.step.RunID == id {
			delete(s.steps, sid)
		}
	}
}

func (s *StateStore) deleteApprovalsOf(runIDs []string) int64 {
	var n int64
	for id, a := range s.approvals {
		if slices.Contains(runIDs, a.approval.RunID) {
			delete(s.approvals, id)
			n++
		}
	}
	return n
}

func (s *StateStore) runIDsWhere(keep func(*runRow) bool) []string {
	var ids []string
	for id, r := range s.runs {
		if keep(r) {
			ids = append(ids, id)
		}
	}
	return ids
}

// deleteRunsWithApprovals is the retention shape: the selected runs and the approvals
// that point at them.
func (s *StateStore) deleteRunsWithApprovals(keep func(*runRow) bool) (runs, approvals int64) {
	ids := s.runIDsWhere(keep)
	approvals = s.deleteApprovalsOf(ids)
	for _, id := range ids {
		s.deleteRun(id)
	}
	return int64(len(ids)), approvals
}

func finishedBefore(r *runRow, cutoff time.Time) bool {
	return r.terminal() && r.run.EndedAt != nil && r.run.EndedAt.Before(cutoff)
}

func (s *StateStore) DeleteRunsEndedBefore(_ context.Context, cutoff time.Time) (int64, error) {
	cutoff = pgTime(cutoff)
	s.mu.Lock()
	defer s.mu.Unlock()
	n, _ := s.deleteRunsWithApprovals(func(r *runRow) bool { return finishedBefore(r, cutoff) })
	return n, nil
}

func (s *StateStore) DeleteEventsReceivedBefore(_ context.Context, cutoff time.Time) (int64, error) {
	cutoff = pgTime(cutoff)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteEvents(func(e *eventRow) bool { return e.record.ReceivedAt.Before(cutoff) }), nil
}

func (s *StateStore) deleteEvents(keep func(*eventRow) bool) int64 {
	var n int64
	for id, e := range s.events {
		if keep(e) {
			delete(s.events, id)
			n++
		}
	}
	return n
}

func settledBefore(d domain.WebhookDelivery, cutoff time.Time) bool {
	return d.CreatedAt.Before(cutoff) && slices.Contains(domain.TerminalDeliveryStatuses, d.Status)
}

func (s *StateStore) DeleteDeliveriesCreatedBefore(_ context.Context, cutoff time.Time) (int64, error) {
	cutoff = pgTime(cutoff)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteDeliveries(func(d domain.WebhookDelivery) bool { return settledBefore(d, cutoff) }), nil
}

func (s *StateStore) deleteDeliveries(keep func(domain.WebhookDelivery) bool) int64 {
	var n int64
	for id, d := range s.deliveries {
		if !keep(d.delivery) {
			continue
		}
		delete(s.deliveries, id)
		n++
		for aid, a := range s.attempts {
			if a.attempt.DeliveryID == id {
				delete(s.attempts, aid)
			}
		}
	}
	return n
}

func (s *StateStore) DeleteSourceDeliveriesCreatedBefore(_ context.Context, cutoff time.Time) (int64, error) {
	cutoff = pgTime(cutoff)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteSourceDeliveries(func(d domain.WebhookSourceDelivery) bool { return d.CreatedAt.Before(cutoff) }), nil
}

func (s *StateStore) deleteSourceDeliveries(keep func(domain.WebhookSourceDelivery) bool) int64 {
	var n int64
	for id, d := range s.sourceDeliveries {
		if !keep(d) {
			continue
		}
		delete(s.sourceDeliveries, id)
		n++
		for aid, a := range s.sourceAttempts {
			if a.DeliveryID == id {
				delete(s.sourceAttempts, aid)
			}
		}
	}
	return n
}

func (s *StateStore) PurgeNamespaceData(_ context.Context, namespaceID string, endedBefore time.Time, tags map[string]string) (domain.NamespacePurgeCounts, error) {
	cutoff := pgTime(endedBefore)
	byAge := !endedBefore.IsZero()
	s.mu.Lock()
	defer s.mu.Unlock()
	var c domain.NamespacePurgeCounts
	c.Runs, c.Approvals = s.deleteRunsWithApprovals(func(r *runRow) bool {
		inScope := r.run.NamespaceID == namespaceID && hasTags(r.tags, tags)
		return inScope && (!byAge || finishedBefore(r, cutoff))
	})
	if len(tags) > 0 {
		return c, nil
	}
	c.Events = s.deleteEvents(func(e *eventRow) bool {
		return e.record.NamespaceID == namespaceID && (!byAge || e.record.ReceivedAt.Before(cutoff))
	})
	c.Deliveries = s.deleteDeliveries(func(d domain.WebhookDelivery) bool {
		return d.NamespaceID == namespaceID && (!byAge || settledBefore(d, cutoff))
	})
	c.SourceDeliveries = s.deleteSourceDeliveries(func(d domain.WebhookSourceDelivery) bool {
		return d.NamespaceID == namespaceID && (!byAge || d.CreatedAt.Before(cutoff))
	})
	return c, nil
}

func (s *StateStore) EraseNamespaceData(_ context.Context, namespaceID string) (domain.NamespaceEraseCounts, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var c domain.NamespaceEraseCounts
	for id, a := range s.approvals {
		if a.approval.NamespaceID == namespaceID {
			delete(s.approvals, id)
			c.Approvals++
		}
	}
	c.Events = s.deleteEvents(func(e *eventRow) bool { return e.record.NamespaceID == namespaceID })
	c.Deliveries = s.deleteDeliveries(func(d domain.WebhookDelivery) bool { return d.NamespaceID == namespaceID })
	runIDs := s.runIDsWhere(func(r *runRow) bool { return r.run.NamespaceID == namespaceID })
	for _, id := range runIDs {
		s.deleteRun(id)
	}
	c.Runs = int64(len(runIDs))
	for id, a := range s.controlActions {
		if a.NamespaceID == namespaceID {
			delete(s.controlActions, id)
			c.ControlActions++
		}
	}
	c.Total = c.Runs + c.Events + c.Deliveries + c.Approvals + c.ControlActions
	c.SourceDeliveries = s.deleteSourceDeliveries(func(d domain.WebhookSourceDelivery) bool { return d.NamespaceID == namespaceID })
	c.Total += c.SourceDeliveries + s.eraseConfig(namespaceID)
	return c, nil
}

// eraseConfig deletes the namespace's configuration rows (sqlstore's eraseConfigTables
// minus the inbound log, counted by the caller) and returns how many went.
func (s *StateStore) eraseConfig(namespaceID string) int64 {
	var n int64
	for id, e := range s.endpoints {
		if e.endpoint.NamespaceID == namespaceID {
			delete(s.endpoints, id)
			n++
		}
	}
	for id, src := range s.sources {
		if src.NamespaceID == namespaceID {
			delete(s.sources, id)
			n++
		}
	}
	for id, t := range s.triggers {
		if t.key.namespaceID == namespaceID {
			delete(s.triggers, id)
			n++
		}
	}
	for key := range s.workflows {
		if key.namespaceID == namespaceID {
			delete(s.workflows, key)
			n++
		}
	}
	kept := s.batches[:0]
	for _, b := range s.batches {
		if b.item.NamespaceID == namespaceID {
			n++
			continue
		}
		kept = append(kept, b)
	}
	s.batches = kept
	for key := range s.debounces {
		if key.namespaceID == namespaceID {
			delete(s.debounces, key)
			n++
		}
	}
	for key := range s.apps {
		if key.namespaceID == namespaceID {
			delete(s.apps, key)
			n++
		}
	}
	return n
}
