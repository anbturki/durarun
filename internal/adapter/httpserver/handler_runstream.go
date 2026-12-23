package httpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/anbturki/durarun/domain"
)

// defaultStreamPoll is the DB-tail cadence when DURARUN_STREAM_POLL_MS is unset.
const defaultStreamPoll = 500 * time.Millisecond

// telemetrySafetyPoll is the relaxed DB-tail cadence used when the telemetry bus is
// wired: a push wakes the drain on each new row, so the poll is only a backstop for a
// dropped frame and need not run at the fast default.
const telemetrySafetyPoll = 5 * time.Second

// streamTelemetry subscribes to the telemetry bus when one is wired. It returns the
// frame channel (nil when absent - a nil channel parks its select case forever, so the
// handler falls back to pure polling), a cancel to defer on handler exit, and the poll
// interval to use (relaxed when push is active). Subscribe before the first DB drain so
// a row committed during that drain still wakes a follow-up drain.
func streamTelemetry(d Deps, poll time.Duration) (<-chan domain.TelemetryFrame, func(), time.Duration) {
	if d.Telemetry == nil {
		return nil, func() {}, poll
	}
	ch, cancel := d.Telemetry.SubscribeTimeline()
	if poll < telemetrySafetyPoll {
		poll = telemetrySafetyPoll
	}
	return ch, cancel, poll
}

// timelineStreamBatch bounds one tail read; a full batch means more rows are
// buffered, so the pump keeps draining without waiting for the next tick.
const timelineStreamBatch = 200

// handleRunStream tails one run's timeline as Server-Sent Events. It reads shared
// storage (no in-process bus), so it is correct whether or not this instance owns
// the run's lease. It replays from ?from=seq on connect, then polls for new rows, and
// returns once the run is terminal and its tail is drained (or the client leaves).
func handleRunStream(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if _, err := ownedRun(r.Context(), d, id); err != nil {
			WriteError(w, err)
			return
		}
		from, _ := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)

		rc, ok := initSSE(w)
		if !ok {
			return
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

		from, done, err := drainTimeline(r.Context(), w, rc, d, id, from)
		if err != nil || done {
			return
		}
		for {
			select {
			case <-r.Context().Done():
				return
			case <-heartbeat.C:
				if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil || rc.Flush() != nil {
					return
				}
			case f := <-tele:
				if f.RunID != id {
					continue
				}
				from, done, err = drainTimeline(r.Context(), w, rc, d, id, from)
				if err != nil || done {
					return
				}
			case <-ticker.C:
				from, done, err = drainTimeline(r.Context(), w, rc, d, id, from)
				if err != nil || done {
					return
				}
			}
		}
	}
}

// drainTimeline emits every timeline row past `from`, then reports done once the
// run is terminal. It re-drains after the terminal check so the terminal frame -
// which may land between the pump and the GetRun - is never dropped.
func drainTimeline(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, d Deps, runID string, from int64) (int64, bool, error) {
	from, err := pumpTimeline(ctx, w, rc, d, runID, from)
	if err != nil {
		return from, false, err
	}
	run, err := d.Reader.GetRun(ctx, runID)
	if err != nil {
		return from, false, err
	}
	if !run.Status.IsTerminal() {
		return from, false, nil
	}
	from, err = pumpTimeline(ctx, w, rc, d, runID, from)
	return from, true, err
}

// pumpTimeline writes frames in seq order until the tail is caught up, returning
// the last seq seen. A full batch means more rows are buffered, so it loops rather
// than wait for the next poll tick.
func pumpTimeline(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, d Deps, runID string, from int64) (int64, error) {
	for {
		frames, err := d.Reader.ListRunTimeline(ctx, domain.ListRunTimelineOptions{
			RunID: runID, From: from, Limit: timelineStreamBatch,
		})
		if err != nil {
			return from, err
		}
		for _, f := range frames {
			writeTimelineFrame(w, runID, f)
			from = f.Seq
		}
		if err := rc.Flush(); err != nil {
			return from, err
		}
		if len(frames) < timelineStreamBatch {
			return from, nil
		}
	}
}

// writeTimelineFrame emits one SSE frame. A frame whose stored payload won't
// unmarshal is skipped (not fatal): the seq still advances so the stream stays
// ordered. The `event:` line carries the kind for raw EventSource consumers; the
// `data:` object repeats it so the SDK can discriminate without reading the line.
func writeTimelineFrame(w http.ResponseWriter, runID string, f domain.TimelineFrame) {
	data, err := timelineFrameJSON(runID, f)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", f.Kind, data)
}

func timelineFrameJSON(runID string, f domain.TimelineFrame) ([]byte, error) {
	return flattenFrameJSON(runID, f.Kind, f.Seq, f.Ts, f.Payload, nil)
}

// flattenFrameJSON renders a timeline row as the stream's data object: the payload
// fields hoisted to the top level alongside kind/seq/ts/runId, plus any extra fields a
// caller layers on (e.g. the namespace stream's historical marker). Shared by the
// per-run and namespace-wide stream handlers; extra is nil for the per-run stream,
// which has no catch-up/live distinction to carry.
func flattenFrameJSON(runID string, kind domain.TimelineKind, seq int64, ts time.Time, payload json.RawMessage, extra map[string]any) ([]byte, error) {
	obj := map[string]any{}
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &obj); err != nil {
			return nil, err
		}
	}
	obj["kind"] = string(kind)
	obj["seq"] = seq
	obj["ts"] = ts.UTC().Format(time.RFC3339Nano)
	obj["runId"] = runID
	for k, v := range extra {
		obj[k] = v
	}
	return json.Marshal(obj)
}
