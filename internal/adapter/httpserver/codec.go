package httpserver

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/internal/problem"
	"github.com/anbturki/durarun/protocol"
)

const (
	contentTypeJSON    = "application/json"
	contentTypeProblem = problem.ContentType
)

// The problem codes of gateway-problem-codes.json this listener answers with by name.
const (
	codeBadRequest               = "bad_request"
	codeUnauthenticated          = "unauthenticated"
	codeForbidden                = "forbidden"
	codeUnprocessable            = "unprocessable"
	codeInternal                 = "internal"
	codeWorkflowNotFound         = "workflow_not_found"
	codeWorkflowRunNotFound      = "workflow_run_not_found"
	codeWorkflowRunFinished      = "workflow_run_finished"
	codeWorkflowRunNotPaused     = "workflow_run_not_paused"
	codeWorkflowStepNotFound     = "workflow_step_not_found"
	codeWorkflowsSuspended       = "workflows_suspended"
	codeCronExpressionInvalid    = "cron_expression_invalid"
	codeScheduleIntervalTooShort = "schedule_interval_too_short"
	codeTimezoneInvalid          = "timezone_invalid"
	codeScheduleNotFound         = "schedule_not_found"
	codeScheduleExternalIDTaken  = "schedule_external_id_taken"
	codeQuotaExceeded            = "quota_exceeded"
	codeTokenNotFound            = "token_not_found"
	codeTokenNotWaiting          = "token_not_waiting"
	codeEventPayloadTooLarge     = "event_payload_too_large"
	codeCursorInvalid            = "cursor_invalid"
	codeEventNameReserved        = "event_name_reserved"
	codeConflict                 = "conflict"
	codeDatabaseReadOnly         = "database_read_only"
)

// clientErr is a caller mistake (a bad query param, a missing field): its text is safe to
// answer as the problem's detail.
type clientErr string

func (e clientErr) Error() string { return string(e) }

// unprocessableErr is a well-formed body naming a value the engine refuses (422); its
// text is safe to answer as the detail.
type unprocessableErr string

func (e unprocessableErr) Error() string { return string(e) }

// Unprocessable is a refusal of a well-formed body, answered 422 with detail.
func Unprocessable(detail string) error { return unprocessableErr(detail) }

type problemBody struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
	Code   string `json:"code"`
	// MinimumIntervalSeconds names, on schedule_interval_too_short, the shortest gap the
	// namespace allows: the embedder reads it into the refusal's fields.
	MinimumIntervalSeconds int `json:"minimumIntervalSeconds,omitempty"`
	members                any
}

// CodedError is an error that names the problem code it is answered as.
type CodedError interface {
	error
	ProblemCode() string
}

// RetryableError is an error that names how soon its caller may try again, answered as
// Retry-After.
type RetryableError interface {
	error
	RetryAfter() time.Duration
}

// WriteJSON answers body as JSON with status.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

type pageDTO[T any] struct {
	Data       []T     `json:"data"`
	NextCursor *string `json:"nextCursor"`
}

// WritePage answers a list as { data, nextCursor }; only a null nextCursor ends it.
func WritePage[T any](w http.ResponseWriter, data []T, next string) {
	page := pageDTO[T]{Data: data}
	if next != "" {
		page.NextCursor = &next
	}
	WriteJSON(w, http.StatusOK, page)
}

// writeProblem answers an RFC 9457 problem with code's status; detail "" takes the code's
// own public wording.
func writeProblem(w http.ResponseWriter, code, detail string) {
	writeProblemOf(w, problemBody{Detail: detail}, code)
}

// WriteProblem answers code's problem in its own public wording, with members (a struct,
// or nil) added after code.
func WriteProblem(w http.ResponseWriter, code string, members any) {
	writeProblemOf(w, problemBody{members: members}, code)
}

// writeProblemOf answers body as code's problem, filling what the code decides.
func writeProblemOf(w http.ResponseWriter, body problemBody, code string) {
	known, found := problem.Lookup(code)
	if !found {
		code = codeInternal
		known, _ = problem.Lookup(code)
	}
	if body.Detail == "" {
		body.Detail = known.Detail
	}
	body.Type = problem.TypeOf(code)
	body.Title = code
	body.Code = code
	body.Status = known.Status
	w.Header().Set("Content-Type", contentTypeProblem)
	w.WriteHeader(known.Status)
	_, _ = w.Write(problemJSON(body))
}

// problemJSON is body encoded as json.Encoder would, its members spliced in after code.
func problemJSON(body problemBody) []byte {
	encoded, _ := json.Marshal(body)
	members, _ := json.Marshal(body.members)
	if body.members != nil && len(members) > len("{}") {
		encoded = append(encoded[:len(encoded)-1], ',')
		encoded = append(encoded, members[1:]...)
	}
	return append(encoded, '\n')
}

// WriteError answers err as its problem; an error the engine does not know is a 500.
func WriteError(w http.ResponseWriter, err error) {
	var tooShort *domain.ScheduleIntervalError
	if errors.As(err, &tooShort) {
		writeProblemOf(w, problemBody{MinimumIntervalSeconds: int(tooShort.Minimum / time.Second)}, codeScheduleIntervalTooShort)
		return
	}
	var retryable RetryableError
	if errors.As(err, &retryable) {
		w.Header().Set("Retry-After", strconv.Itoa(int(retryable.RetryAfter()/time.Second)))
	}
	code, detail := problemFor(err)
	if code == codeInternal {
		// An unmapped error is a server fault; its text (often a driver message) stays in the log.
		slog.Error("request failed", "err", err)
	}
	writeProblem(w, code, detail)
}

// problemFor maps an engine error to its problem code and, for a caller mistake, the detail.
func problemFor(err error) (string, string) {
	var ce clientErr
	if errors.As(err, &ce) {
		return codeBadRequest, string(ce)
	}
	var coded CodedError
	if errors.As(err, &coded) {
		return coded.ProblemCode(), ""
	}
	var ue unprocessableErr
	if errors.As(err, &ue) {
		return codeUnprocessable, string(ue)
	}
	if detail, refused := webhookRefusal(err); refused {
		return codeUnprocessable, detail
	}
	if code, named := namedCode(err); named {
		return code, ""
	}
	status := statusForError(err)
	if status == http.StatusBadRequest {
		return codeBadRequest, err.Error()
	}
	return problem.CodeForStatus(status), ""
}

func namedCode(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrRunNotFound):
		return codeWorkflowRunNotFound, true
	case errors.Is(err, domain.ErrStepNotFound):
		return codeWorkflowStepNotFound, true
	case errors.Is(err, domain.ErrWorkflowNotFound):
		return codeWorkflowNotFound, true
	case errors.Is(err, domain.ErrNamespaceSuspended):
		return codeWorkflowsSuspended, true
	case errors.Is(err, domain.ErrDatabaseReadOnly):
		return codeDatabaseReadOnly, true
	case errors.Is(err, domain.ErrRunTerminal):
		return codeWorkflowRunFinished, true
	case errors.Is(err, domain.ErrRunNotPaused):
		return codeWorkflowRunNotPaused, true
	case errors.Is(err, domain.ErrInvalidSuspendReason):
		return codeUnprocessable, true
	case errors.Is(err, domain.ErrScheduleNotFound):
		return codeScheduleNotFound, true
	case errors.Is(err, domain.ErrScheduleExternalIDTaken):
		return codeScheduleExternalIDTaken, true
	case errors.Is(err, domain.ErrScheduleLimitReached), errors.Is(err, domain.ErrQueuedRunLimitReached):
		return codeQuotaExceeded, true
	case errors.Is(err, domain.ErrTokenNotFound):
		return codeTokenNotFound, true
	case errors.Is(err, domain.ErrTokenNotWaiting):
		return codeTokenNotWaiting, true
	case errors.Is(err, domain.ErrPayloadTooLarge):
		return codeEventPayloadTooLarge, true
	case errors.Is(err, domain.ErrEventNameReserved):
		return codeEventNameReserved, true
	case errors.Is(err, schedules.ErrCron):
		return codeCronExpressionInvalid, true
	case errors.Is(err, schedules.ErrTimezone):
		return codeTimezoneInvalid, true
	case errors.Is(err, ErrCursorInvalid):
		return codeCursorInvalid, true
	}
	return "", false
}

// webhookRefusal is the detail of an endpoint URL or secret the write rules refused.
func webhookRefusal(err error) (string, bool) {
	var url webhookcfg.URLRefusedError
	if errors.As(err, &url) {
		return "The webhook URL is refused: " + string(url.Refusal) + ".", true
	}
	if errors.Is(err, webhookcfg.ErrSecretInvalid) {
		return "The webhook secret must be whsec_ and the base64 of 24 to 64 bytes.", true
	}
	return "", false
}

func statusForError(err error) int {
	switch {
	case errors.Is(err, domain.ErrEventNotFound), errors.Is(err, domain.ErrWebhookDeliveryNotFound),
		errors.Is(err, domain.ErrWebhookEndpointNotFound), errors.Is(err, domain.ErrNamespaceNotFound):
		return http.StatusNotFound
	case errors.Is(err, domain.ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, domain.ErrForbidden), errors.Is(err, domain.ErrReservedApp):
		return http.StatusForbidden
	case errors.Is(err, domain.ErrUnknownWorkflow), errors.Is(err, webhookcfg.ErrInvalid), errors.Is(err, registry.ErrInvalid),
		errors.Is(err, domain.ErrInvalidEventData), errors.Is(err, domain.ErrInvalidTag),
		errors.Is(err, domain.ErrInvalidEventField):
		return http.StatusBadRequest
	case errors.Is(err, domain.ErrRunnerNotFound):
		return http.StatusBadGateway
	case errors.Is(err, domain.ErrLeaseHeld), errors.Is(err, domain.ErrStepConflict),
		errors.Is(err, domain.ErrRunNotTerminal), errors.Is(err, domain.ErrRunNotPausable),
		errors.Is(err, domain.ErrWebhookTokenTaken), errors.Is(err, domain.ErrWebhookDeliveryActive),
		errors.Is(err, domain.ErrWebhookEndpointNameTaken), errors.Is(err, domain.ErrWebhookEndpointURLTaken),
		errors.Is(err, webhookcfg.ErrEndpointDisabled):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

const maxBodyBytes = protocol.MaxMessageBytes

// readJSON decodes the body strictly: an unknown member is a drifted caller, refused.
func readJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst)
}

// DecodeBody decodes the JSON request body into dst, answering the 400 itself on failure.
func DecodeBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := readJSON(w, r, dst); err != nil {
		writeProblem(w, codeBadRequest, "The request body is not valid JSON for this route.")
		return false
	}
	return true
}
