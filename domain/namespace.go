package domain

import "time"

const DefaultNamespaceID = "default"

// Namespace is the engine's tenant-scoping row. A non-nil SuspendedAt
// refuses new top-level runs for the namespace.
type Namespace struct {
	ID          string
	Slug        string
	SuspendedAt *time.Time
	// ConcurrencyLimit caps runs holding a live lease at once across the whole
	// namespace, layered above the per-workflow cap. 0 means unlimited.
	ConcurrencyLimit int
	// SuspendReason is set while suspended; empty on a namespace suspended before reasons.
	SuspendReason SuspendReason
	Limits        NamespaceLimits
	LimitsVersion int64
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

func (o Namespace) Suspended() bool { return o.SuspendedAt != nil }

// App is a routing scope within a namespace, identified by (NamespaceID, Name) and recorded
// on first sight. Workflows and runners belong to an app.
type App struct {
	NamespaceID string
	Name        string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}
