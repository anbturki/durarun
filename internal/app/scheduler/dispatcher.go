package scheduler

import "slices"

// pendingPerWorker bounds the ready runs the dispatcher holds per worker; past it the
// scheduler stops reading the queue until a worker frees.
const pendingPerWorker = 8

// dispatcher hands ready runs to workers round robin across namespaces. A namespace
// holding its cap of workers takes another only while no other namespace has a run
// waiting.
type dispatcher struct {
	workers, cap int
	busy         int
	inUse        map[string]int
	pending      map[string][]string
	order        []string
	// last is the namespace served most recently and resume the position after it: the
	// rotation continues after last while it is listed, else at resume, so a namespace
	// that leaves and rejoins never takes the turn of one that was waiting.
	last    string
	resume  int
	waiting int
}

func newDispatcher(workers, cap int) *dispatcher {
	return &dispatcher{workers: workers, cap: cap, inUse: map[string]int{}, pending: map[string][]string{}}
}

// shareCap is the most workers one namespace holds while another has work waiting.
func shareCap(workers int, share float64) int {
	if share <= 0 || share >= 1 {
		return workers
	}
	return max(int(float64(workers)*share), 1)
}

func (d *dispatcher) add(namespace, runID string) {
	if _, known := d.pending[namespace]; !known {
		d.order = append(d.order, namespace)
	}
	d.pending[namespace] = append(d.pending[namespace], runID)
	d.waiting++
}

func (d *dispatcher) full() bool { return d.waiting >= d.workers*pendingPerWorker }

// next is the run a free worker takes now, false when no worker is free or no run may go.
func (d *dispatcher) next() (runID, namespace string, ok bool) {
	if d.busy >= d.workers || d.waiting == 0 {
		return "", "", false
	}
	start := d.resume
	if served := slices.Index(d.order, d.last); served >= 0 {
		start = served + 1
	}
	for i := range d.order {
		at := (start + i) % len(d.order)
		namespace = d.order[at]
		if len(d.pending[namespace]) > 0 && d.mayTake(namespace) {
			d.last, d.resume = namespace, at+1
			return d.take(namespace), namespace, true
		}
	}
	return "", "", false
}

func (d *dispatcher) mayTake(namespace string) bool {
	return d.inUse[namespace] < d.cap || d.waiting == len(d.pending[namespace])
}

func (d *dispatcher) take(namespace string) string {
	queue := d.pending[namespace]
	runID := queue[0]
	d.pending[namespace] = queue[1:]
	d.waiting--
	d.busy++
	d.inUse[namespace]++
	if len(d.pending[namespace]) == 0 {
		d.forget(namespace)
	}
	return runID
}

// forget drops an idle namespace from the rotation so the order never grows unbounded.
func (d *dispatcher) forget(namespace string) {
	if d.inUse[namespace] > 0 {
		return
	}
	delete(d.pending, namespace)
	if i := slices.Index(d.order, namespace); i >= 0 {
		d.order = slices.Delete(d.order, i, i+1)
		if i < d.resume {
			d.resume--
		}
	}
}

func (d *dispatcher) done(namespace string) {
	d.busy--
	d.inUse[namespace]--
	if d.inUse[namespace] <= 0 {
		delete(d.inUse, namespace)
		if len(d.pending[namespace]) == 0 {
			d.forget(namespace)
		}
	}
}

// drainPending hands every run still waiting, with its namespace, to requeue.
func (d *dispatcher) drainPending(requeue func(namespace, runID string)) {
	for _, namespace := range d.order {
		for _, runID := range d.pending[namespace] {
			requeue(namespace, runID)
		}
	}
	clear(d.pending)
	d.order, d.waiting = nil, 0
}
