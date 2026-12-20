// Package fake provides hand-written test doubles for the domain ports.
package fake

import (
	"sync"
	"time"
)

// Clock is a manually-advanced clock. It makes sleep/timeout behavior
// deterministic in tests without real waiting.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

func NewClock(t time.Time) *Clock { return &Clock{now: t} }

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
