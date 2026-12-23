package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/anbturki/durarun/domain"
)

func (s *Store) txExecCount(ctx context.Context, tx *sql.Tx, query string, args ...any) (int64, error) {
	res, err := tx.ExecContext(ctx, s.d.rebind(query), args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// PurgeNamespaceData deletes one namespace's run/event/delivery data in a single
// transaction. workflow_run's steps, timeline, and run tags cascade via foreign keys;
// webhook_delivery's attempts cascade too. approval carries no run FK, so it is deleted
// explicitly for the runs being purged. control_action is deliberately kept.
// A zero endedBefore purges everything in the namespace; a non-zero value scopes each
// table to its retention cutoff, mirroring the global sweep's terminal-only discipline.
// When tags is non-empty the purge narrows to runs matching ALL tags (index-backed EXISTS
// on run_tag, the same seek the run listing uses) and their cascaded children; events and
// deliveries are input-scoped, not run-tagged, so they are left intact in that case.
func (s *Store) PurgeNamespaceData(ctx context.Context, namespaceID string, endedBefore time.Time, tags map[string]string) (domain.NamespacePurgeCounts, error) {
	var c domain.NamespacePurgeCounts
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		runWhere := `namespace_id = ?`
		runArgs := []any{namespaceID}
		if !endedBefore.IsZero() {
			runWhere += ` AND ended_at < ? AND status IN ` + sqlTerminalStatuses
			runArgs = append(runArgs, s.d.timeArg(endedBefore))
		}
		for key, value := range tags {
			runWhere += ` AND EXISTS (SELECT 1 FROM run_tag t WHERE t.run_id = workflow_run.id AND t.namespace_id = ? AND t.key = ? AND t.value = ?)`
			runArgs = append(runArgs, namespaceID, key, value)
		}
		purgedRuns := `SELECT id FROM workflow_run WHERE ` + runWhere

		var err error
		if c.Approvals, err = s.txExecCount(ctx, tx, `DELETE FROM approval WHERE run_id IN (`+purgedRuns+`)`, runArgs...); err != nil {
			return fmt.Errorf("purge approvals: %w", err)
		}
		if c.Runs, err = s.txExecCount(ctx, tx, `DELETE FROM workflow_run WHERE `+runWhere, runArgs...); err != nil {
			return fmt.Errorf("purge runs: %w", err)
		}

		// A tag-scoped purge targets runs by their own tags. Events and deliveries carry no
		// run tags (they are input-scoped), so narrowing by tag leaves them untouched.
		if len(tags) > 0 {
			return nil
		}

		eventWhere := `namespace_id = ?`
		eventArgs := []any{namespaceID}
		if !endedBefore.IsZero() {
			eventWhere = `namespace_id = ? AND received_at < ?`
			eventArgs = []any{namespaceID, s.d.timeArg(endedBefore)}
		}
		if c.Events, err = s.txExecCount(ctx, tx, `DELETE FROM workflow_event WHERE `+eventWhere, eventArgs...); err != nil {
			return fmt.Errorf("purge events: %w", err)
		}

		deliveryWhere := `namespace_id = ?`
		deliveryArgs := []any{namespaceID}
		if !endedBefore.IsZero() {
			deliveryWhere = `namespace_id = ? AND created_at < ? AND status IN ` + sqlTerminalDeliveryStatuses
			deliveryArgs = []any{namespaceID, s.d.timeArg(endedBefore)}
		}
		if c.Deliveries, err = s.txExecCount(ctx, tx, `DELETE FROM webhook_delivery WHERE `+deliveryWhere, deliveryArgs...); err != nil {
			return fmt.Errorf("purge deliveries: %w", err)
		}

		// The inbound logs retain the payloads a tenant sent us, which is the data a purge
		// is asked for most often. Their attempt rows cascade. They carry no terminal
		// status to respect: a recorded delivery is already settled when it is written.
		inboundWhere := `namespace_id = ?`
		inboundArgs := []any{namespaceID}
		if !endedBefore.IsZero() {
			inboundWhere = `namespace_id = ? AND created_at < ?`
			inboundArgs = []any{namespaceID, s.d.timeArg(endedBefore)}
		}
		for _, table := range sourceDeliveryTables {
			removed, err := s.txExecCount(ctx, tx, `DELETE FROM `+table+` WHERE `+inboundWhere, inboundArgs...)
			if err != nil {
				return fmt.Errorf("purge %s: %w", table, err)
			}
			c.SourceDeliveries += removed
		}
		return nil
	})
	if err != nil {
		return domain.NamespacePurgeCounts{}, err
	}
	return c, nil
}

// sourceDeliveryTables are the inbound delivery logs, one per ingress kind. A purge
// deletes from each, so adding an ingress kind is one entry here rather than another
// statement someone has to remember to write.
var sourceDeliveryTables = []string{
	"webhook_source_delivery",
}

// eraseConfigTables are the namespace-scoped config/operational tables a full erasure
// deletes on top of the run/event/delivery data and the audit log. Every table here has
// a namespace_id column; children without one (workflow_step) cascade from their parent.
// The inbound delivery logs precede their sources, and workflow_trigger precedes
// workflow_definition, so each explicit delete is FK-safe. Delivery attempt rows are not
// listed: they cascade from their delivery.
//
// The ingress delivery log belongs here, not only as config: it stores raw customer
// payloads at rest, so leaving it behind would make an erasure incomplete on exactly the
// data an erasure exists to remove.
const (
	scheduleTable = "workflow_schedule"
	tokenTable    = "wait_token"
)

var eraseConfigTables = []string{
	"webhook_endpoint",
	"webhook_source_delivery",
	"webhook_source",
	"workflow_trigger",
	"workflow_definition",
	"runner_workflow",
	"runner_endpoint",
	"batch_pending",
	"debounce_pending",
	"app",
	scheduleTable,
	tokenTable,
}

// EraseNamespaceData removes every namespace-scoped row for a GDPR erasure in one
// transaction: the run/event/delivery/approval data, the control audit log, and
// the inbound webhook delivery log plus the rest of the config/operational
// tables in eraseConfigTables. Steps, timeline, run tags, and
// delivery attempts cascade from their parents. The namespace row is left to the
// provisioning seam. Idempotent: a re-run touches zero rows.
func (s *Store) EraseNamespaceData(ctx context.Context, namespaceID string) (domain.NamespaceEraseCounts, error) {
	var c domain.NamespaceEraseCounts
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var err error
		if c.Approvals, err = s.txExecCount(ctx, tx, `DELETE FROM approval WHERE namespace_id = ?`, namespaceID); err != nil {
			return fmt.Errorf("erase approvals: %w", err)
		}
		if c.Events, err = s.txExecCount(ctx, tx, `DELETE FROM workflow_event WHERE namespace_id = ?`, namespaceID); err != nil {
			return fmt.Errorf("erase events: %w", err)
		}
		if c.Deliveries, err = s.txExecCount(ctx, tx, `DELETE FROM webhook_delivery WHERE namespace_id = ?`, namespaceID); err != nil {
			return fmt.Errorf("erase deliveries: %w", err)
		}
		if c.Runs, err = s.txExecCount(ctx, tx, `DELETE FROM workflow_run WHERE namespace_id = ?`, namespaceID); err != nil {
			return fmt.Errorf("erase runs: %w", err)
		}
		if c.ControlActions, err = s.txExecCount(ctx, tx, `DELETE FROM control_action WHERE namespace_id = ?`, namespaceID); err != nil {
			return fmt.Errorf("erase control actions: %w", err)
		}
		c.Total = c.Runs + c.Events + c.Deliveries + c.Approvals + c.ControlActions
		for _, table := range eraseConfigTables {
			n, err := s.txExecCount(ctx, tx, `DELETE FROM `+table+` WHERE namespace_id = ?`, namespaceID)
			if err != nil {
				return fmt.Errorf("erase %s: %w", table, err)
			}
			// The inbound logs are counted as well as totalled: an erasure receipt that
			// reported zero payloads removed, having removed them, would read as a failure
			// to erase exactly the data the request was about.
			if slices.Contains(sourceDeliveryTables, table) {
				c.SourceDeliveries += n
			}
			switch table {
			case scheduleTable:
				c.Schedules = n
			case tokenTable:
				c.Tokens = n
			}
			c.Total += n
		}
		return nil
	})
	if err != nil {
		return domain.NamespaceEraseCounts{}, err
	}
	return c, nil
}
