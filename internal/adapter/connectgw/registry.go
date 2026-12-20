package connectgw

import "sync"

// registry tracks live connections by id. Routing reaches a connection through
// the persisted conn:// url -> trimmed id -> this map.
type registry struct {
	mu   sync.RWMutex
	byID map[string]*conn
}

func newRegistry() *registry { return &registry{byID: map[string]*conn{}} }

// putWithin adds c unless its namespace already holds limit sockets; limit 0 is no cap.
func (r *registry) putWithin(c *conn, limit int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if limit > 0 && r.countLocked(c.namespace) >= limit {
		return false
	}
	r.byID[c.id] = c
	return true
}

func (r *registry) countLocked(namespace string) int {
	n := 0
	for _, c := range r.byID {
		if c.namespace == namespace {
			n++
		}
	}
	return n
}

func (r *registry) get(id string) *conn {
	r.mu.RLock()
	c := r.byID[id]
	r.mu.RUnlock()
	return c
}

// admittedWith lists the namespace's sockets admitted with keyID.
func (r *registry) admittedWith(namespace, keyID string) []*conn {
	return r.matching(func(c *conn) bool { return c.namespace == namespace && c.keyID == keyID })
}

// inNamespace lists every socket of the namespace.
func (r *registry) inNamespace(namespace string) []*conn {
	return r.matching(func(c *conn) bool { return c.namespace == namespace })
}

func (r *registry) count(namespace string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.countLocked(namespace)
}

func (r *registry) matching(keep func(*conn) bool) []*conn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*conn
	for _, c := range r.byID {
		if keep(c) {
			out = append(out, c)
		}
	}
	return out
}

func (r *registry) remove(id string) {
	r.mu.Lock()
	delete(r.byID, id)
	r.mu.Unlock()
}
