package httpserver

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/schedules"
)

// namespaceLimitsDTO is NamespaceLimits in the embedder's own units, the units of
// WORKFLOW_SETTING_KINDS (days and hours), so no conversion sits between the two planes.
type namespaceLimitsDTO struct {
	MaxStepsPerRun    int `json:"maxStepsPerRun"`
	MaxConcurrentRuns int `json:"maxConcurrentRuns"`
	MaxQueuedRuns     int `json:"maxQueuedRuns"`
	MaxSchedules      int `json:"maxSchedules"`
	// MinScheduleIntervalSeconds is absent from an embedder older than the limit:
	// zero reads as the default (domain.DefaultMinScheduleInterval).
	MinScheduleIntervalSeconds int `json:"minScheduleIntervalSeconds"`
	MaxConnections             int `json:"maxConnections"`
	MaxStepOutputBytes         int `json:"maxStepOutputBytes"`
	MaxRunStateBytes           int `json:"maxRunStateBytes"`
	MaxEventPayloadBytes       int `json:"maxEventPayloadBytes"`
	MaxEventsPerSend           int `json:"maxEventsPerSend"`
	MaxRunDurationDays         int `json:"maxRunDurationDays"`
	RetentionDays              int `json:"retentionDays"`
	TransitionLookbackHours    int `json:"transitionLookbackHours"`
}

const (
	day  = 24 * time.Hour
	hour = time.Hour
)

// domain maps the wire limits; a run's longest sleep is its own longest life.
func (l namespaceLimitsDTO) domain() domain.NamespaceLimits {
	runDuration := time.Duration(l.MaxRunDurationDays) * day
	return domain.NamespaceLimits{
		MaxStepsPerRun: l.MaxStepsPerRun, MaxConcurrentRuns: l.MaxConcurrentRuns, MaxQueuedRuns: l.MaxQueuedRuns,
		MaxSchedules: l.MaxSchedules, MaxConnections: l.MaxConnections, MaxStepOutputBytes: l.MaxStepOutputBytes,
		MaxRunStateBytes: l.MaxRunStateBytes, MaxEventPayloadBytes: l.MaxEventPayloadBytes, MaxEventsPerSend: l.MaxEventsPerSend,
		MinScheduleInterval: time.Duration(l.MinScheduleIntervalSeconds) * time.Second,
		MaxRunDuration:      runDuration,
		MaxSleep:            runDuration,
		Retention:           time.Duration(l.RetentionDays) * day,
		TransitionLookback:  time.Duration(l.TransitionLookbackHours) * hour,
	}
}

func (l namespaceLimitsDTO) negative() bool {
	counts := []int{
		l.MaxStepsPerRun, l.MaxConcurrentRuns, l.MaxQueuedRuns, l.MaxSchedules, l.MaxConnections,
		l.MaxStepOutputBytes, l.MaxRunStateBytes, l.MaxEventPayloadBytes, l.MaxEventsPerSend,
		l.MaxRunDurationDays, l.RetentionDays, l.TransitionLookbackHours, l.MinScheduleIntervalSeconds,
	}
	return slices.ContainsFunc(counts, func(n int) bool { return n < 0 })
}

func toNamespaceLimitsDTO(l domain.NamespaceLimits) namespaceLimitsDTO {
	return namespaceLimitsDTO{
		MaxStepsPerRun: l.MaxStepsPerRun, MaxConcurrentRuns: l.MaxConcurrentRuns, MaxQueuedRuns: l.MaxQueuedRuns,
		MaxSchedules: l.MaxSchedules, MaxConnections: l.MaxConnections, MaxStepOutputBytes: l.MaxStepOutputBytes,
		MaxRunStateBytes: l.MaxRunStateBytes, MaxEventPayloadBytes: l.MaxEventPayloadBytes, MaxEventsPerSend: l.MaxEventsPerSend,
		MinScheduleIntervalSeconds: int(l.MinScheduleGap() / time.Second),
		MaxRunDurationDays:         int(l.MaxRunDuration / day),
		RetentionDays:              int(l.Retention / day),
		TransitionLookbackHours:    int(l.TransitionLookback / hour),
	}
}

type ensureNamespaceRequest struct {
	LimitsVersion int64              `json:"limitsVersion"`
	Limits        namespaceLimitsDTO `json:"limits"`
}

type namespaceDTO struct {
	ID            string             `json:"id"`
	LimitsVersion int64              `json:"limitsVersion"`
	Limits        namespaceLimitsDTO `json:"limits"`
	Suspended     bool               `json:"suspended"`
	SuspendReason string             `json:"suspendReason,omitempty"`
	SuspendedAt   string             `json:"suspendedAt,omitempty"`
}

func toNamespaceDTO(ns domain.Namespace) namespaceDTO {
	return namespaceDTO{
		ID: ns.ID, LimitsVersion: ns.LimitsVersion, Limits: toNamespaceLimitsDTO(ns.Limits),
		Suspended: ns.Suspended(), SuspendReason: string(ns.SuspendReason), SuspendedAt: isoOrEmpty(ns.SuspendedAt),
	}
}

// handleEnsureNamespace creates the namespace or applies a newer limits version; an
// equal or older version answers the stored state unchanged.
func handleEnsureNamespace(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ensureNamespaceRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if req.LimitsVersion < 1 || req.Limits.negative() {
			writeProblem(w, codeUnprocessable, "limitsVersion must be at least 1 and every limit zero or more.")
			return
		}
		ns, err := d.Namespaces.EnsureNamespace(r.Context(), domain.NamespaceSpec{
			ID: NamespaceOf(r), Limits: req.Limits.domain(), LimitsVersion: req.LimitsVersion,
		})
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toNamespaceDTO(ns))
	}
}

type suspendNamespaceRequest struct {
	Reason domain.SuspendReason `json:"reason"`
}

func handleSuspendNamespace(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req suspendNamespaceRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		ns, _, err := d.Namespaces.SuspendNamespaceFor(r.Context(), NamespaceOf(r), req.Reason, d.Now())
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toNamespaceDTO(ns))
	}
}

func handleResumeNamespace(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ns, _, err := d.Namespaces.SetNamespaceSuspended(r.Context(), NamespaceOf(r), nil)
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toNamespaceDTO(ns))
	}
}

type closeConnectionsRequest struct {
	KeyID string `json:"keyId"`
}

type closeConnectionsDTO struct {
	Closed int `json:"closed"`
}

// handleCloseConnections closes the sockets admitted with keyId, or, with no keyId, every
// socket of the namespace (the namespace's deletion).
func handleCloseConnections(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req closeConnectionsRequest
		if err := readJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeProblem(w, codeBadRequest, "The request body is not valid JSON for this route.")
			return
		}
		namespaceID := NamespaceOf(r)
		if req.KeyID == "" {
			WriteJSON(w, http.StatusOK, closeConnectionsDTO{Closed: d.Connections.CloseAll(namespaceID)})
			return
		}
		WriteJSON(w, http.StatusOK, closeConnectionsDTO{Closed: d.Connections.CloseByKey(namespaceID, req.KeyID)})
	}
}

// namespaceCountsDTO is what each limit measures now, named for its limit without "max".
type namespaceCountsDTO struct {
	QueuedRuns     int `json:"queuedRuns"`
	ConcurrentRuns int `json:"concurrentRuns"`
	Schedules      int `json:"schedules"`
	Connections    int `json:"connections"`
}

func handleNamespaceCounts(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespaceID := NamespaceOf(r)
		if _, err := d.Namespaces.Namespace(r.Context(), namespaceID); err != nil {
			WriteError(w, err)
			return
		}
		counts, err := d.Counts.NamespaceCounts(r.Context(), namespaceID, d.Now())
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, namespaceCountsDTO{
			QueuedRuns: counts.QueuedRuns, ConcurrentRuns: counts.ConcurrentRuns,
			Schedules: counts.Schedules, Connections: d.Connections.ConnectionCount(namespaceID),
		})
	}
}

// maxCronPreviews is the most fire times one preview answers.
const maxCronPreviews = 10

const DefaultCronTimezone = "UTC"

type cronPreviewRequest struct {
	Cron     string `json:"cron"`
	Timezone string `json:"timezone"`
	Count    int    `json:"count"`
}

// cronPreview is the expression's next fire times; a horizon reached early ends the list.
func cronPreview(parser domain.CronParser, req cronPreviewRequest, now time.Time) ([]string, error) {
	next, err := schedules.NextFire(parser, req.Cron, req.Timezone, now)
	if err != nil {
		return nil, err
	}
	expr := schedules.Expression(req.Cron, req.Timezone)
	times := make([]string, 0, req.Count)
	for len(times) < req.Count && !next.IsZero() {
		times = append(times, next.UTC().Format(time.RFC3339))
		if next, err = parser.Next(expr, next); err != nil {
			return nil, schedules.ErrCron
		}
	}
	return times, nil
}

// handleCronPreview answers the next fire times, so one parser (this one) answers every
// preview and the embedder never parses cron.
func handleCronPreview(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req cronPreviewRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if req.Count < 1 || req.Count > maxCronPreviews {
			writeProblem(w, codeUnprocessable, "count must be between 1 and 10.")
			return
		}
		if req.Timezone == "" {
			req.Timezone = DefaultCronTimezone
		}
		times, err := cronPreview(d.Cron, req, d.Now())
		if err != nil {
			WriteError(w, err)
			return
		}
		WritePage(w, times, "")
	}
}
