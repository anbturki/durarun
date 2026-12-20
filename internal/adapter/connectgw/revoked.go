package connectgw

import (
	"sync"
	"time"
)

// maxRevokedKeys bounds the revoked-key memory; past it the entry nearest its expiry
// goes first, which only matters if this many keys are revoked within one TTL.
const maxRevokedKeys = 10_000

type revokedKey struct{ namespace, keyID string }

// revokedKeys remembers each key closed for revocation until every admission credential the edge
// could still hold for it has expired: a close is one-shot, and an edge serving a cached
// key set issues fresh tokens for the key until it learns of the revocation. Per process,
// as the sockets themselves are (one engine replica per database set).
type revokedKeys struct {
	ttl time.Duration
	now func() time.Time

	mu    sync.Mutex
	until map[revokedKey]time.Time
}

func newRevokedKeys(ttl time.Duration, now func() time.Time) *revokedKeys {
	return &revokedKeys{ttl: ttl, now: now, until: map[revokedKey]time.Time{}}
}

func (r *revokedKeys) add(namespace, keyID string) {
	if r.ttl <= 0 || keyID == "" {
		return
	}
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pruneLocked(now)
	if len(r.until) >= maxRevokedKeys {
		r.dropSoonestLocked()
	}
	r.until[revokedKey{namespace, keyID}] = now.Add(r.ttl)
}

func (r *revokedKeys) has(namespace, keyID string) bool {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	until, ok := r.until[revokedKey{namespace, keyID}]
	if ok && !now.Before(until) {
		delete(r.until, revokedKey{namespace, keyID})
		return false
	}
	return ok
}

func (r *revokedKeys) pruneLocked(now time.Time) {
	for key, until := range r.until {
		if !now.Before(until) {
			delete(r.until, key)
		}
	}
}

func (r *revokedKeys) dropSoonestLocked() {
	var soonest revokedKey
	var at time.Time
	for key, until := range r.until {
		if at.IsZero() || until.Before(at) {
			soonest, at = key, until
		}
	}
	delete(r.until, soonest)
}
