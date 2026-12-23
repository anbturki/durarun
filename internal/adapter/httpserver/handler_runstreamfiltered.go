package httpserver

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/anbturki/durarun/domain"
)

// runFrameFilter selects which run-status frames the namespace stream delivers, using the
// same axes as GET /runs: app / workflow / status / tags (AND across tag keys). status is
// read from the frame's own payload; app / workflow / tags are run attributes not carried on
// the frame (see domain.RunStatusPayload) and are resolved once per run id and cached.
type runFrameFilter struct {
	app      string
	workflow string
	status   domain.RunStatus
	tags     map[string]string
}

func runFrameFilterFrom(r *http.Request) runFrameFilter {
	q := r.URL.Query()
	return runFrameFilter{
		app:      q.Get("app"),
		workflow: q.Get("workflow"),
		status:   domain.RunStatus(q.Get("status")),
		tags:     parseTagFilters(q),
	}
}

func (f runFrameFilter) empty() bool {
	return f.app == "" && f.workflow == "" && f.status == "" && len(f.tags) == 0
}

// needsRunAttrs reports whether matching requires the run's attributes. A status-only (or
// empty) filter matches from the frame payload alone, so it needs no run read.
func (f runFrameFilter) needsRunAttrs() bool {
	return f.app != "" || f.workflow != "" || len(f.tags) > 0
}

func (f runFrameFilter) matchStatus(payload json.RawMessage) bool {
	if f.status == "" {
		return true
	}
	var p domain.RunStatusPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return false
	}
	return domain.RunStatus(p.Status) == f.status
}

func (f runFrameFilter) matchRun(run domain.Run) bool {
	if f.app != "" && run.App != f.app {
		return false
	}
	if f.workflow != "" && run.WorkflowName != f.workflow {
		return false
	}
	return tagsMatch(run.Tags, f.tags)
}

// tagsMatch is the AND-across-keys tag predicate: the Go-side mirror of the GET /runs?tag.k=v
// filter (every key in want must be present with the same value).
func tagsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// keeper returns the per-frame predicate for this filter, or nil when nothing is filtered (so
// the stream stays the unfiltered firehose). When the filter needs run attributes it resolves
// each run once via GetRun and caches it - run app/workflow/tags are fixed at creation, so one
// read per run id is enough and a busy namespace costs one read per distinct run, not per
// frame. A run that cannot be resolved (e.g. a delete/read race) is treated as non-matching.
func (f runFrameFilter) keeper(ctx context.Context, d Deps) framePredicate {
	if f.empty() {
		return nil
	}
	needAttrs := f.needsRunAttrs()
	cache := map[string]domain.Run{}
	return func(frame domain.NamespaceTimelineFrame) bool {
		// The status axis is a run-level filter, so gate only run_status frames with it;
		// a step_status frame carries a step status, not a run status, and is admitted or
		// rejected purely by the app/workflow/tag axes below.
		if frame.Kind == domain.TimelineKindRunStatus && !f.matchStatus(frame.Payload) {
			return false
		}
		if !needAttrs {
			return true
		}
		run, ok := cache[frame.RunID]
		if !ok {
			resolved, err := d.Reader.GetRun(ctx, frame.RunID)
			if err != nil {
				return false
			}
			cache[frame.RunID] = resolved
			run = resolved
		}
		return f.matchRun(run)
	}
}
