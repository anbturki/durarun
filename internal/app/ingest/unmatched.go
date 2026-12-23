package ingest

import (
	"log/slog"
	"sync"
	"time"

	"github.com/anbturki/durarun/protocol"
)

// unmatchedReportInterval is how often one event name may say again that nothing is
// listening for it. An unmatched event is worth knowing about and is not worth a line each:
// a busy source whose events name a workflow nobody registered would otherwise turn a
// warning into the volume of the source itself.
const unmatchedReportInterval = time.Minute

// unmatchedNames bounds what the tally remembers. The key is caller-influenced - a mapping
// can derive an event name from the record - so an unbounded map would let a topic with a
// high-cardinality name field grow it without limit.
const unmatchedNames = 1024

// unmatchedTally rate-limits the no-match warning per event name, and counts what it
// suppressed so the next line says how often it has been happening rather than implying it
// happened once.
type unmatchedTally struct {
	mu   sync.Mutex
	seen map[string]*unmatchedName
}

type unmatchedName struct {
	nextReport  time.Time
	sinceReport int
}

func (t *unmatchedTally) report(log *slog.Logger, now time.Time, req protocol.EventRequest) {
	t.mu.Lock()
	held, suppressed := t.due(now, req)
	t.mu.Unlock()

	if !held {
		return
	}
	log.Warn("event matched no workflow and no waiters",
		"event", req.Name, "app", req.App, "suppressed", suppressed)
}

func (t *unmatchedTally) due(now time.Time, req protocol.EventRequest) (report bool, suppressed int) {
	if t.seen == nil {
		t.seen = make(map[string]*unmatchedName, 8)
	}
	key := req.App + "\x00" + req.Name
	held, known := t.seen[key]
	if !known {
		if len(t.seen) >= unmatchedNames {
			clear(t.seen)
		}
		t.seen[key] = &unmatchedName{nextReport: now.Add(unmatchedReportInterval)}
		return true, 0
	}
	if now.Before(held.nextReport) {
		held.sinceReport++
		return false, 0
	}
	suppressed = held.sinceReport
	held.sinceReport = 0
	held.nextReport = now.Add(unmatchedReportInterval)
	return true, suppressed
}
