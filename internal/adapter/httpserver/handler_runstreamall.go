package httpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// namespaceStreamLookback is how much overlap each poll re-queries. Timestamps can commit out
// of order, so a strict ts cursor would drop a row that became visible just behind the
// watermark; re-scanning this window and deduping by (run_id, seq) catches the straggler.
const namespaceStreamLookback = 2 * time.Second

const namespaceStreamBatch = 500

// framePredicate decides whether a run-status frame is delivered to a subscriber. A nil
// predicate delivers every frame (the unfiltered firehose); a non-nil one is the filtered
// stream's app/workflow/status/tags match (see handler_runstreamfiltered.go).
type framePredicate func(domain.NamespaceTimelineFrame) bool

// handleRunStreamAll tails a namespace's timeline as SSE, delivering every run's status
// transitions (the unfiltered firehose) or - when the request carries app/workflow/status/tags
// query params - only the matching frames. Two opt-ins generalize it into the namespace-wide
// transition stream: ?kinds=run_status,step_status also carries step-level frames,
// and ?since=<RFC3339 ts> resumes the tail from a persisted cursor instead of connect time.
// Both default to the original run-status-only, tail-from-connect firehose so existing
// watchAll/watchFiltered consumers are unaffected. Filtering is a per-frame predicate; the
// tail mechanics are identical (see streamNamespaceTimeline).
func handleRunStreamAll(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		filter := runFrameFilterFrom(r)
		kinds := parseTimelineKinds(r)
		requested := parseSince(r.URL.Query().Get("since"))
		maxLookback, err := transitionMaxLookback(r.Context(), d, NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		now := time.Now()
		cursor := resolveSinceCursor(requested, maxLookback, now)
		if cursor.clamped {
			d.Log.Warn("watchTransitions since predates max lookback, clamping",
				"requested", cursor.requested, "effective", cursor.effective, "maxLookback", maxLookback)
		}
		streamNamespaceTimeline(d, w, r, filter.keeper(r.Context(), d), kinds, cursor, now)
	}
}

// transitionMaxLookback is the bound on ?since: the namespace's transitionLookbackHours,
// else Deps.TransitionMaxLookback, else domain.DefaultTransitionMaxLookback.
func transitionMaxLookback(ctx context.Context, d Deps, namespaceID string) (time.Duration, error) {
	if d.Namespaces != nil {
		ns, err := d.Namespaces.Namespace(ctx, namespaceID)
		if err != nil {
			return 0, err
		}
		if ns.Limits.TransitionLookback > 0 {
			return ns.Limits.TransitionLookback, nil
		}
	}
	if d.TransitionMaxLookback > 0 {
		return d.TransitionMaxLookback, nil
	}
	return domain.DefaultTransitionMaxLookback, nil
}

// sinceCursor is a ?since request resolved against the max-lookback bound. effective is
// what the stream actually resumes from; clamped is set when requested predated the bound
// and had to be pulled forward, in which case the stream surfaces a cursor_clamped frame
// (see writeCursorClampedFrame) rather than silently honoring a stale cursor.
type sinceCursor struct {
	effective   time.Time
	requested   time.Time
	maxLookback time.Duration
	clamped     bool
}

func resolveSinceCursor(requested time.Time, maxLookback time.Duration, now time.Time) sinceCursor {
	if requested.IsZero() {
		return sinceCursor{}
	}
	floor := now.Add(-maxLookback)
	if requested.Before(floor) {
		return sinceCursor{effective: floor, requested: requested, maxLookback: maxLookback, clamped: true}
	}
	return sinceCursor{effective: requested, requested: requested}
}

// parseTimelineKinds reads ?kinds=a,b and keeps only the values in the transition set
// (run_status, step_status); anything else - including log/ai_chunk, reserved to per-run
// watch to bound firehose volume - is dropped. An absent or fully-unknown param defaults to
// run_status only, so a caller that omits it gets the original firehose.
func parseTimelineKinds(r *http.Request) []domain.TimelineKind {
	raw := r.URL.Query().Get("kinds")
	if raw == "" {
		return []domain.TimelineKind{domain.TimelineKindRunStatus}
	}
	out := make([]domain.TimelineKind, 0, len(domain.TransitionTimelineKinds))
	for _, part := range strings.Split(raw, ",") {
		k := domain.TimelineKind(strings.TrimSpace(part))
		if slices.Contains(domain.TransitionTimelineKinds, k) && !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return []domain.TimelineKind{domain.TimelineKindRunStatus}
	}
	return out
}

// streamNamespaceTimeline tails a namespace's timeline as SSE, writing each frame of the
// requested kinds that keep admits (keep nil delivers all). There is no global seq across runs,
// so it tails by ts: each poll re-queries a short lookback window and dedupes by (run_id, seq),
// because timestamps can commit out of order. Delivery is at-least-once - a dropped or replayed
// frame self-heals, and the consumer dedupes on (runId, seq). Each connection is its own
// goroutine writing to its own client, so a slow consumer stalls only itself; its telemetry
// channel fills and drops (bounded, never blocks the publisher) and the poll backstop replays
// what the push missed. A non-zero cursor.effective resumes from that ts instead of connect
// time; liveBoundary (the request's connect-time "now") is every frame's historical/live
// cutoff - a frame timestamped before it is catch-up replay, at or after it is live.
func streamNamespaceTimeline(d Deps, w http.ResponseWriter, r *http.Request, keep framePredicate, kinds []domain.TimelineKind, cursor sinceCursor, liveBoundary time.Time) {
	namespace := NamespaceOf(r)
	wanted := make(map[domain.TimelineKind]bool, len(kinds))
	for _, k := range kinds {
		wanted[k] = true
	}

	rc, ok := initSSE(w)
	if !ok {
		return
	}
	if cursor.clamped {
		writeCursorClampedFrame(w, cursor)
		if rc.Flush() != nil {
			return
		}
	}

	poll := d.StreamPoll
	if poll <= 0 {
		poll = defaultStreamPoll
	}
	tele, cancelTele, poll := streamTelemetry(d, poll)
	defer cancelTele()

	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	heartbeat := time.NewTicker(streamHeartbeat)
	defer heartbeat.Stop()

	// Resume from the cursor when given; otherwise tail forward from connect time (the
	// dashboard refetches the whole list on the first frame, so it needs no history).
	// seen dedupes the re-scanned overlap.
	watermark := liveBoundary.Add(-namespaceStreamLookback)
	if !cursor.effective.IsZero() {
		watermark = cursor.effective
	}
	seen := map[string]time.Time{}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil || rc.Flush() != nil {
				return
			}
		case f := <-tele:
			if f.NamespaceID != namespace || !wanted[f.Kind] {
				continue
			}
			next, err := pumpNamespaceTimeline(r.Context(), w, rc, d, namespace, kinds, watermark, seen, keep, liveBoundary)
			if err != nil {
				return
			}
			watermark = next
		case <-ticker.C:
			next, err := pumpNamespaceTimeline(r.Context(), w, rc, d, namespace, kinds, watermark, seen, keep, liveBoundary)
			if err != nil {
				return
			}
			watermark = next
		}
	}
}

// pumpNamespaceTimeline emits the run-status frames in the lookback window that have not been
// seen and that keep admits, returns the advanced watermark (the max ts scanned), and prunes
// the seen-set back to the lookback window so it stays bounded. The watermark and seen-set
// advance for every scanned frame, matched or not, so a filtered-out straggler never holds
// the window open or gets re-evaluated. liveBoundary tags each emitted frame historical or
// live (see writeNamespaceFrame).
func pumpNamespaceTimeline(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, d Deps, namespace string, kinds []domain.TimelineKind, watermark time.Time, seen map[string]time.Time, keep framePredicate, liveBoundary time.Time) (time.Time, error) {
	frames, err := d.Reader.ListNamespaceTimeline(ctx, domain.ListNamespaceTimelineOptions{
		NamespaceID: namespace, Kinds: kinds, Since: watermark.Add(-namespaceStreamLookback), Limit: namespaceStreamBatch,
	})
	if err != nil {
		return watermark, err
	}
	for _, f := range frames {
		key := f.RunID + ":" + strconv.FormatInt(f.Seq, 10)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = f.Ts
		if keep == nil || keep(f) {
			writeNamespaceFrame(w, f, liveBoundary)
		}
		if f.Ts.After(watermark) {
			watermark = f.Ts
		}
	}
	if err := rc.Flush(); err != nil {
		return watermark, err
	}
	cutoff := watermark.Add(-namespaceStreamLookback)
	for k, ts := range seen {
		if ts.Before(cutoff) {
			delete(seen, k)
		}
	}
	return watermark, nil
}

// writeNamespaceFrame emits one namespace-stream frame, tagged historical when its ts
// predates liveBoundary (a caught-up replay row) or live otherwise. Per-frame rather than a
// one-shot "caught up" sentinel: delivery here is already at-least-once and poll-replayed
// (see streamNamespaceTimeline), so a stateless flag on every row survives a dropped write or
// a mid-catch-up reconnect the same way (RunID, Seq) dedup does, where a single sentinel frame
// could be missed and never resent. Debezium's per-record `source.snapshot` marker on its
// change events is the same shape of solution to the same problem (a snapshot/streaming
// split that survives connector restarts because it rides every record, not one boundary
// event).
func writeNamespaceFrame(w http.ResponseWriter, f domain.NamespaceTimelineFrame, liveBoundary time.Time) {
	extra := map[string]any{"historical": f.Ts.Before(liveBoundary)}
	data, err := flattenFrameJSON(f.RunID, f.Kind, f.Seq, f.Ts, f.Payload, extra)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", f.Kind, data)
}

// cursorClampedEvent is the SSE event (and frame "kind") a stream emits once, immediately
// after connecting, when the caller's ?since predated the server's max lookback bound. It is
// a one-shot notice tied to this connection's request, not a persisted timeline row, so unlike
// a timeline frame it is not replayed by the poll backstop if the write is lost - a reconnect
// with the same stale since simply re-derives and re-emits it.
const cursorClampedEvent = "cursor_clamped"

// cursorClampedFrame is the wire shape of the clamp notice: what the caller asked for, what
// the stream actually resumed from, and the bound that forced the difference - enough for a
// client to surface "your cursor was N old, we started you from the bound instead" rather than
// silently deciding for them.
type cursorClampedFrame struct {
	Kind           string `json:"kind"`
	RequestedSince string `json:"requestedSince"`
	EffectiveSince string `json:"effectiveSince"`
	MaxLookbackMs  int64  `json:"maxLookbackMs"`
}

func writeCursorClampedFrame(w http.ResponseWriter, cursor sinceCursor) {
	frame := cursorClampedFrame{
		Kind:           cursorClampedEvent,
		RequestedSince: cursor.requested.UTC().Format(time.RFC3339Nano),
		EffectiveSince: cursor.effective.UTC().Format(time.RFC3339Nano),
		MaxLookbackMs:  cursor.maxLookback.Milliseconds(),
	}
	data, err := json.Marshal(frame)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", cursorClampedEvent, data)
}
