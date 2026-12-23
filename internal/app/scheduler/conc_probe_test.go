package scheduler

import (
	"context"
	"sync"

	"github.com/anbturki/durarun/internal/app/orchestrator"
)

// concProbe records the peak number of RunOnce calls in flight at once and holds
// each call until release is closed, so a test can observe true parallelism. It
// signals `reached` once `target` calls are concurrently in flight.
type concProbe struct {
	mu        sync.Mutex
	cur, peak int
	target    int
	reachedCh chan struct{}
	reached   sync.Once
	release   chan struct{}
}

func newConcProbe(target int) *concProbe {
	return &concProbe{target: target, reachedCh: make(chan struct{}), release: make(chan struct{})}
}

func (p *concProbe) RunOnce(ctx context.Context, _ string) (orchestrator.Outcome, error) {
	p.mu.Lock()
	p.cur++
	if p.cur > p.peak {
		p.peak = p.cur
	}
	hit := p.cur == p.target
	p.mu.Unlock()
	if hit {
		p.reached.Do(func() { close(p.reachedCh) })
	}
	select {
	case <-p.release:
	case <-ctx.Done():
	}
	p.mu.Lock()
	p.cur--
	p.mu.Unlock()
	return orchestrator.Outcome{Kind: orchestrator.Done}, nil
}

func (p *concProbe) peakVal() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peak
}
