package dedupe

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/domain"
)

// Gate is the persistence a caller-supplied dedupe id is claimed through. The sql store
// satisfies it.
type Gate interface {
	ClaimDedupe(ctx context.Context, scope, key string, expiresAt, now time.Time) (bool, error)
	ReleaseDedupe(ctx context.Context, scope, key string) error
}

// Claim is one caller-supplied dedupe id in its scope; an empty ID dedupes nothing.
type Claim struct {
	Scope string
	ID    string
}

// Once runs do unless claim's id was already claimed in its scope within
// domain.DefaultDedupeWindow, in which case it answers deduped and runs nothing.
//
// The claim is taken before the work, so it is given back whenever do fails: left held,
// it would answer the next attempt at the identical request "already handled" for work
// nobody did, and a caller retrying on its own would move past it as a success.
func Once(ctx context.Context, gate Gate, clock domain.Clock, log *slog.Logger, claim Claim, do func() error) (deduped bool, err error) {
	if claim.ID == "" {
		return false, do()
	}
	now := clock.Now()
	fresh, err := gate.ClaimDedupe(ctx, claim.Scope, claim.ID, now.Add(domain.DefaultDedupeWindow), now)
	if err != nil {
		return false, err
	}
	if !fresh {
		return true, nil
	}
	if err := do(); err != nil {
		release(ctx, gate, log, claim)
		return false, err
	}
	return false, nil
}

func release(ctx context.Context, gate Gate, log *slog.Logger, claim Claim) {
	err := gate.ReleaseDedupe(context.WithoutCancel(ctx), claim.Scope, claim.ID)
	if err != nil && log != nil {
		log.Error("releasing an unused dedupe claim failed, so a retry of this request will be reported as already handled",
			"scope", claim.Scope, "dedupeId", claim.ID, "err", err)
	}
}
