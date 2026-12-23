package fake

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

const (
	maxSeriesRows       = 5000
	defaultSessionLimit = 100
	maxSessionLimit     = 500
	percentileP50       = 0.50
	percentileP95       = 0.95
)

// matchesListing is sqlstore's runListConds for one row.
func (s *StateStore) matchesListing(r *runRow, opts domain.ListRunsOptions) bool {
	run := r.run
	checks := []bool{
		run.NamespaceID == opts.NamespaceID,
		opts.App == "" || run.App == opts.App,
		!opts.ExcludeReservedApps || !domain.AppReserved(s.reserved, run.App),
		opts.WorkflowName == "" || run.WorkflowName == opts.WorkflowName,
		statusMatches(run.Status, opts.Status),
		opts.TriggerKind == "" || run.TriggerKind == opts.TriggerKind,
		opts.EventID == "" || run.SourceEventID == opts.EventID,
		opts.Session == "" || run.Session == opts.Session,
		opts.ReplayOf == "" || run.ReplayOf == opts.ReplayOf,
		opts.BuildID == "" || run.BuildID == opts.BuildID,
		opts.ParentRunID == "" || run.ParentRunID == opts.ParentRunID,
		opts.Since.IsZero() || !run.StartedAt.Before(pgTime(opts.Since)),
		opts.Snapshot.IsZero() || !run.StartedAt.After(pgTime(opts.Snapshot)),
		hasTags(r.tags, opts.Tags),
		opts.Search == "" || r.matchesSearch(opts.Search, opts.SearchPayload),
	}
	return !slices.Contains(checks, false)
}

func statusMatches(status, filter domain.RunStatus) bool {
	switch filter {
	case "", domain.RunStatusAllFilter:
		return true
	case domain.RunStatusActiveFilter:
		return slices.Contains(domain.InFlightStatuses, status)
	}
	return status == filter
}

func hasTags(tags, want map[string]string) bool {
	for k, v := range want {
		if got, ok := tags[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// matchesSearch mirrors `id LIKE p OR workflow_name LIKE p OR app LIKE p`, widened to
// `input::text ILIKE p OR result::text ILIKE p OR error::text ILIKE p`, with p = %search%.
func (r *runRow) matchesSearch(search string, payload bool) bool {
	pattern := "%" + search + "%"
	like := likeMatcher(pattern, false)
	if like(r.run.ID) || like(r.run.WorkflowName) || like(r.run.App) {
		return true
	}
	if !payload {
		return false
	}
	ilike := likeMatcher(pattern, true)
	for _, col := range [][]byte{r.run.Input, r.run.Result, r.errJSON} {
		if len(col) > 0 && ilike(jsonbText(col)) {
			return true
		}
	}
	return false
}

func (s *StateStore) listingRows(opts domain.ListRunsOptions) []*runRow {
	var rows []*runRow
	for _, r := range s.runs {
		if s.matchesListing(r, opts) {
			rows = append(rows, r)
		}
	}
	return rows
}

type orderKey struct {
	text     string
	number   int64
	started  time.Time
	id       string
	numeric  bool
	hasValue bool
}

func runOrderKey(r *runRow, sort domain.RunSortKey) orderKey {
	k := orderKey{started: r.run.StartedAt, id: r.run.ID, hasValue: !sort.IsDefault()}
	switch sort {
	case domain.RunSortWorkflow:
		k.text = r.run.WorkflowName
	case domain.RunSortStatus:
		k.text = string(r.run.Status)
	case domain.RunSortApp:
		k.text = r.run.App
	case domain.RunSortDuration:
		k.numeric, k.number = true, -1
		if r.run.DurationMs != nil {
			k.number = *r.run.DurationMs
		}
	}
	return k
}

func cursorKey(opts domain.ListRunsOptions) (orderKey, error) {
	k := orderKey{started: pgTime(opts.CursorStarted), id: opts.CursorID, hasValue: !opts.Sort.IsDefault()}
	switch {
	case opts.Sort == domain.RunSortDuration:
		n, err := strconv.ParseInt(opts.CursorValue, 10, 64)
		if err != nil {
			return orderKey{}, err
		}
		k.numeric, k.number = true, n
	case k.hasValue:
		k.text = opts.CursorValue
	}
	return k, nil
}

func (a orderKey) compare(b orderKey) int {
	if a.hasValue {
		if c := a.compareValue(b); c != 0 {
			return c
		}
	}
	if c := a.started.Compare(b.started); c != 0 {
		return c
	}
	return strings.Compare(a.id, b.id)
}

func (a orderKey) compareValue(b orderKey) int {
	if !a.numeric {
		return strings.Compare(a.text, b.text)
	}
	switch {
	case a.number < b.number:
		return -1
	case a.number > b.number:
		return 1
	}
	return 0
}

func (s *StateStore) ListRuns(_ context.Context, opts domain.ListRunsOptions) ([]domain.Run, error) {
	var cursor orderKey
	if opts.CursorID != "" {
		var err error
		if cursor, err = cursorKey(opts); err != nil {
			return nil, fmt.Errorf("list runs: invalid cursor: %w", err)
		}
	}
	direction := 1
	if opts.Desc {
		direction = -1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []*runRow
	for _, r := range s.listingRows(opts) {
		pastCursor := opts.CursorID == "" || direction*runOrderKey(r, opts.Sort).compare(cursor) > 0
		if pastCursor {
			rows = append(rows, r)
		}
	}
	slices.SortFunc(rows, func(a, b *runRow) int {
		return direction * runOrderKey(a, opts.Sort).compare(runOrderKey(b, opts.Sort))
	})
	if opts.Limit > 0 {
		rows = limitRows(rows, opts.Limit)
	}
	out := make([]domain.Run, len(rows))
	for i, r := range rows {
		out[i] = s.fullRun(r, true)
	}
	return out, nil
}

func (s *StateStore) RunStatusCounts(_ context.Context, opts domain.ListRunsOptions) (map[domain.RunStatus]int, error) {
	opts.Status = ""
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[domain.RunStatus]int{}
	for _, r := range s.listingRows(opts) {
		out[r.run.Status]++
	}
	return out, nil
}

// bucketOf mirrors FLOOR(EXTRACT(EPOCH FROM started_at) / width) * width.
func bucketOf(t time.Time, width int) int64 {
	micros := t.UnixMicro()
	span := int64(width) * int64(time.Second/time.Microsecond)
	q := micros / span
	if micros%span < 0 {
		q--
	}
	return q * int64(width)
}

func (s *StateStore) RunTimeSeries(_ context.Context, opts domain.ListRunsOptions, bucketSecs int) ([]domain.RunSeriesPoint, error) {
	if bucketSecs < 1 {
		bucketSecs = 1
	}
	opts.Status = ""
	s.mu.Lock()
	defer s.mu.Unlock()
	type slotKey struct {
		bucket int64
		status domain.RunStatus
	}
	slots := map[slotKey]*domain.RunSeriesPoint{}
	durations := map[int64][]float64{}
	for _, r := range s.listingRows(opts) {
		k := slotKey{bucketOf(r.run.StartedAt, bucketSecs), r.run.Status}
		p, ok := slots[k]
		if !ok {
			p = &domain.RunSeriesPoint{BucketUnix: k.bucket, Status: k.status}
			slots[k] = p
		}
		p.Count++
		if d := r.run.DurationMs; d != nil {
			p.SumMs += *d
			p.MaxMs = max(p.MaxMs, *d)
			if r.terminal() {
				durations[k.bucket] = append(durations[k.bucket], float64(*d))
			}
		}
	}
	keys := sortedKeys(slots, func(a, b slotKey) int {
		if a.bucket != b.bucket {
			return int(b.bucket - a.bucket)
		}
		return strings.Compare(string(b.status), string(a.status))
	})
	keys = limitRows(keys, maxSeriesRows)
	slices.Reverse(keys)
	out := make([]domain.RunSeriesPoint, len(keys))
	for i, k := range keys {
		p := *slots[k]
		if values := durations[k.bucket]; len(values) > 0 {
			p50, p95 := percentileCont(values, percentileP50), percentileCont(values, percentileP95)
			p.P50Ms, p.P95Ms = &p50, &p95
		}
		out[i] = p
	}
	return out, nil
}

// percentileCont is Postgres percentile_cont: linear interpolation between the two
// ordered values around fraction*(n-1), rounded to whole milliseconds.
func percentileCont(values []float64, fraction float64) int64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	pos := fraction * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	v := sorted[lo] + (pos-float64(lo))*(sorted[hi]-sorted[lo])
	return int64(math.Round(v))
}

func (s *StateStore) ListSessions(_ context.Context, opts domain.ListRunsOptions, limit int) ([]domain.SessionSummary, error) {
	limit = clampLimit(limit, defaultSessionLimit, maxSessionLimit)
	opts.Status = ""
	s.mu.Lock()
	defer s.mu.Unlock()
	sessions := map[string]*domain.SessionSummary{}
	for _, r := range s.listingRows(opts) {
		sum, ok := sessions[r.run.Session]
		if !ok {
			sum = &domain.SessionSummary{Session: r.run.Session, StatusCounts: map[domain.RunStatus]int{}, FirstStartedAt: r.run.StartedAt, LastStartedAt: r.run.StartedAt}
			sessions[r.run.Session] = sum
		}
		sum.RunCount++
		sum.StatusCounts[r.run.Status]++
		if r.run.StartedAt.Before(sum.FirstStartedAt) {
			sum.FirstStartedAt = r.run.StartedAt
		}
		if r.run.StartedAt.After(sum.LastStartedAt) {
			sum.LastStartedAt = r.run.StartedAt
		}
		tokens, cost := s.sessionUsage(r.run.ID)
		if tokens != nil {
			sum.AITokens = addInt(sum.AITokens, *tokens)
		}
		if cost != nil {
			sum.AICost = addFloat(sum.AICost, *cost)
		}
	}
	out := make([]domain.SessionSummary, 0, len(sessions))
	for _, sum := range sessions {
		out = append(out, *sum)
	}
	slices.SortFunc(out, func(a, b domain.SessionSummary) int {
		if c := b.LastStartedAt.Compare(a.LastStartedAt); c != 0 {
			return c
		}
		return strings.Compare(b.Session, a.Session)
	})
	return limitRows(out, limit), nil
}

// sessionUsage is the per-run step aggregate ListSessions joins: tokens only when the run
// reported input or output tokens on some step, cost when some step reported one.
func (s *StateStore) sessionUsage(runID string) (*int64, *float64) {
	var tokens *int64
	var cost *float64
	reported := false
	var sum int64
	for _, st := range s.steps {
		if st.step.RunID != runID {
			continue
		}
		reported = reported || st.usage.reportsInOut()
		sum += st.usage.tokenSum()
		if st.usage.cost != nil {
			cost = addFloat(cost, *st.usage.cost)
		}
	}
	if reported {
		tokens = &sum
	}
	return tokens, cost
}
