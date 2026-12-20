package connectgw

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// invokeReply is what an in-flight Invoke awaits: a runner result, or an error
// if the connection dropped before the result arrived.
type invokeReply struct {
	status int
	body   json.RawMessage
	err    error
}

// conn is one live runner connection. The read loop delivers results to pending
// channels keyed by correlation id; Invoke goroutines write frames concurrently
// (coder/websocket serializes concurrent writes internally).
type conn struct {
	id        string
	namespace string
	keyID     string
	app       string
	runner    string
	url       string
	ws        *websocket.Conn
	// slots bounds the invokes in flight to the runner's maxConcurrency; nil is unbounded.
	slots       chan struct{}
	draining    atomic.Bool
	connectedAt time.Time

	mu      sync.Mutex
	pending map[string]chan invokeReply
}

type connIdentity struct {
	id, namespace, keyID, app, runner, url string
	maxConcurrency                         int
	connectedAt                            time.Time
}

func newConn(identity connIdentity, ws *websocket.Conn) *conn {
	c := &conn{
		id: identity.id, namespace: identity.namespace, keyID: identity.keyID,
		app: identity.app, runner: identity.runner, url: identity.url, ws: ws,
		connectedAt: identity.connectedAt,
		pending:     map[string]chan invokeReply{},
	}
	if identity.maxConcurrency > 0 {
		c.slots = make(chan struct{}, identity.maxConcurrency)
	}
	return c
}

// acquire waits for an invoke slot; release must follow a nil return.
func (c *conn) acquire(ctx context.Context) error {
	if c.slots == nil {
		return nil
	}
	select {
	case c.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) release() {
	if c.slots != nil {
		<-c.slots
	}
}

func (c *conn) write(ctx context.Context, env Envelope) error {
	return wsjson.Write(ctx, c.ws, env)
}

func (c *conn) addPending(id string) chan invokeReply {
	ch := make(chan invokeReply, 1)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	return ch
}

func (c *conn) removePending(id string) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// deliver routes a result to its waiting Invoke. Non-blocking: the channel is
// buffered and read at most once, so a late delivery after a timeout is dropped.
func (c *conn) deliver(id string, r invokeReply) {
	c.mu.Lock()
	ch, ok := c.pending[id]
	c.mu.Unlock()
	if !ok {
		return
	}
	select {
	case ch <- r:
	default:
	}
}

func (c *conn) inFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

func (c *conn) isPending(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.pending[id]
	return ok
}

// onlyPending is the id of the one invoke in flight, or "" when there are none or several.
func (c *conn) onlyPending() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pending) != 1 {
		return ""
	}
	for id := range c.pending {
		return id
	}
	return ""
}

// failPending releases every waiting Invoke with err when the connection closes.
func (c *conn) failPending(err error) {
	c.mu.Lock()
	for id, ch := range c.pending {
		select {
		case ch <- invokeReply{err: err}:
		default:
		}
		delete(c.pending, id)
	}
	c.mu.Unlock()
}
