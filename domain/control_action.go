package domain

import (
	"encoding/json"
	"time"
)

// ControlActionKind is closed: a new action adds a constant here and to ControlActionKinds.
// A retired kind is removed from both: stored rows still read back with their string, but
// the ?action= filter accepts only kinds that are still written.
type ControlActionKind string

const (
	ControlCancel          ControlActionKind = "cancel"
	ControlPause           ControlActionKind = "pause"
	ControlResume          ControlActionKind = "resume"
	ControlReplay          ControlActionKind = "replay"
	ControlRetryFromStep   ControlActionKind = "retry_from_step"
	ControlBulkReplay      ControlActionKind = "bulk_replay"
	ControlBulkCancel      ControlActionKind = "bulk_cancel"
	ControlForkCompare     ControlActionKind = "fork_compare"
	ControlApprove         ControlActionKind = "approve"
	ControlDeny            ControlActionKind = "deny"
	ControlPurgeData       ControlActionKind = "purge_data"
	ControlTriggerWorkflow ControlActionKind = "trigger_workflow"

	// ControlApprovalTimeout is a gate the clock closed under onTimeout fail: the run
	// is failed with nobody having decided. It is not a deny - an auditor filtering
	// deny is asking for human refusals, and must not be handed runs a deadline killed.
	ControlApprovalTimeout ControlActionKind = "approval_timeout"

	// The namespace suspension actions target the namespace itself and leave RunID empty.
	ControlNamespaceSuspend ControlActionKind = "namespace_suspend"
	ControlNamespaceResume  ControlActionKind = "namespace_resume"
)

var ControlActionKinds = []ControlActionKind{
	ControlCancel, ControlPause, ControlResume, ControlReplay, ControlRetryFromStep, ControlBulkReplay,
	ControlBulkCancel, ControlForkCompare, ControlApprove, ControlDeny, ControlApprovalTimeout,
	ControlPurgeData, ControlTriggerWorkflow,
	ControlNamespaceSuspend, ControlNamespaceResume,
}

func (k ControlActionKind) Valid() bool {
	for _, v := range ControlActionKinds {
		if k == v {
			return true
		}
	}
	return false
}

// ControlAction is one audit-log entry. RunID is "" for a bulk action (targets a
// filter, not one run); NewRunID is "" for cancel/pause/resume (no fork produced).
type ControlAction struct {
	ID          string
	NamespaceID string
	Action      ControlActionKind
	RunID       string
	NewRunID    string
	Actor       string
	Detail      json.RawMessage
	CreatedAt   time.Time
}

// ListControlActionsOptions filters the audit log. RunID matches entries targeting
// that run or forking into it, so a run's full control history reads in one query.
type ListControlActionsOptions struct {
	NamespaceID string
	Action      ControlActionKind
	RunID       string
	Limit       int
}
