package domain

// NamespacePurgeCounts reports how many rows a namespace purge removed, per table.
// Only rows deleted by an explicit statement are counted; cascaded children (steps,
// timeline, run tags, delivery attempts) are not.
type NamespacePurgeCounts struct {
	Runs   int64
	Events int64
	// Deliveries is outbound: what the engine sent to a webhook endpoint.
	Deliveries int64
	// SourceDeliveries is inbound: the webhook deliveries that arrived, the payloads the
	// tenant sent us.
	SourceDeliveries int64
	Approvals        int64
}

func (c NamespacePurgeCounts) Total() int64 {
	return c.Runs + c.Events + c.Deliveries + c.SourceDeliveries + c.Approvals
}

// NamespaceEraseCounts reports a full namespace erasure: the run/event/delivery data
// an equivalent purge removes, plus the control audit log. Total is every row removed
// by an explicit delete or crypto-shredded across all namespace-scoped tables (cascaded
// children excluded).
type NamespaceEraseCounts struct {
	NamespacePurgeCounts
	ControlActions int64
	Schedules      int64
	Tokens         int64
	Total          int64
}
