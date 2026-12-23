package ingest

import (
	"context"

	"github.com/anbturki/durarun/domain"
)

// SuspendedReasons is a store that can tell why a namespace it reads as suspended starts no
// run (a read-only run database, on an engine that serves many databases).
type SuspendedReasons interface {
	SuspendedReason(ctx context.Context, namespaceID string) error
}

func (i *Ingestor) suspendedReason(ctx context.Context, namespaceID string) error {
	if reasons, ok := i.deps.Store.(SuspendedReasons); ok {
		return reasons.SuspendedReason(ctx, namespaceID)
	}
	return domain.ErrNamespaceSuspended
}
