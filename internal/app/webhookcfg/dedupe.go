package webhookcfg

import (
	"context"
	"errors"

	"github.com/anbturki/durarun/internal/app/dedupe"
)

// ErrDeduped is a write whose dedupe id was already used for the same write within
// domain.DefaultDedupeWindow: nothing was written, and no result is given back, since a
// secret is shown once and never kept to show again.
var ErrDeduped = errors.New("webhook write already made under this dedupe id")

type writeKind string

const (
	writeCreate    writeKind = "webhook_endpoint_create"
	writeUpdate    writeKind = "webhook_endpoint_update"
	writeRotate    writeKind = "webhook_endpoint_rotate"
	writeTest      writeKind = "webhook_endpoint_test"
	writeRedeliver writeKind = "webhook_delivery_redeliver"
)

// Each write kind claims in its own scope, as the workflows writes do (internal/app/control).
// A scope naming an endpoint or delivery is built only from one the namespace owns, whose
// engine-issued id holds no ":", so no two namespaces' scopes can be the same string.
func createScope(namespaceID string) string { return string(writeCreate) + ":" + namespaceID }

func resourceScope(kind writeKind, namespaceID, id string) string {
	return string(kind) + ":" + namespaceID + ":" + id
}

func (s *Service) once(ctx context.Context, scope, dedupeID string, do func() error) error {
	deduped, err := dedupe.Once(ctx, s.store, s.clock, s.log, dedupe.Claim{Scope: scope, ID: dedupeID}, do)
	if err != nil {
		return err
	}
	if deduped {
		return ErrDeduped
	}
	return nil
}
