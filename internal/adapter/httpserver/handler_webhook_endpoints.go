package httpserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
)

// validDeliveryStatusFilter refuses an unknown ?status= with a 400 naming the accepted
// values, so a typo reads as an error rather than a silent empty page.
func validDeliveryStatusFilter(status string) error {
	if status == "" || domain.DeliveryStatus(status).Valid() {
		return nil
	}
	accepted := make([]string, len(domain.DeliveryStatuses))
	for i, s := range domain.DeliveryStatuses {
		accepted[i] = string(s)
	}
	return clientErr(fmt.Sprintf("invalid status %q: accepted values are %s", status, strings.Join(accepted, ", ")))
}

// validDeliveryEventTypeFilter refuses an ?eventType= no delivery can carry with a 400,
// as validDeliveryStatusFilter does, so a typo never reads as an empty page.
func validDeliveryEventTypeFilter(eventType string) error {
	if eventType == "" || domain.WebhookEventType(eventType).Delivered() {
		return nil
	}
	return clientErr(fmt.Sprintf("invalid eventType %q: not an event a delivery carries", eventType))
}

// deliveryFilter is what ?status=, ?app=, ?endpointId= and ?eventType= narrow the log to.
type deliveryFilter struct {
	Status     string
	App        string
	EndpointID string
	EventType  string
}

func deliveryFilterOf(q url.Values) deliveryFilter {
	return deliveryFilter{
		Status:     q.Get("status"),
		App:        q.Get("app"),
		EndpointID: q.Get("endpointId"),
		EventType:  q.Get("eventType"),
	}
}

// webhookDeliveryPage reads one keyset page of the namespace's outbound delivery log
// (newest first) and the cursor for the next page. The filters are part of the query, so a
// page is short only when the log is. It over-fetches by one to tell whether another page
// follows without a COUNT.
func webhookDeliveryPage(ctx context.Context, d Deps, namespace string, filter deliveryFilter, cursor string, limit int) ([]webhookDeliveryDTO, string, error) {
	if err := validDeliveryStatusFilter(filter.Status); err != nil {
		return nil, "", err
	}
	if err := validDeliveryEventTypeFilter(filter.EventType); err != nil {
		return nil, "", err
	}
	cursorAt, cursorID, err := decodeDeliveryCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	deliveries, err := d.Reader.ListWebhookDeliveries(ctx, domain.ListWebhookDeliveriesOptions{
		NamespaceID:     namespace,
		Status:          domain.DeliveryStatus(filter.Status),
		App:             filter.App,
		EndpointID:      filter.EndpointID,
		EventType:       domain.WebhookEventType(filter.EventType),
		Limit:           limit + 1,
		CursorCreatedAt: cursorAt,
		CursorID:        cursorID,
	})
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(deliveries) > limit {
		deliveries = deliveries[:limit]
		last := deliveries[len(deliveries)-1]
		next = encodeDeliveryCursor(last.CreatedAt, last.ID)
	}
	out := make([]webhookDeliveryDTO, 0, len(deliveries))
	for _, dd := range deliveries {
		out = append(out, toWebhookDeliveryDTO(dd))
	}
	return out, next, nil
}

// handleListWebhookDeliveries serves the namespace-scoped outbound delivery log, newest
// first, with keyset pagination over (created_at, id).
func handleListWebhookDeliveries(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		out, next, err := webhookDeliveryPage(r.Context(), d, NamespaceOf(r), deliveryFilterOf(q), q.Get("cursor"), ParseLimit(q.Get("limit")))
		if err != nil {
			WriteError(w, err)
			return
		}
		WritePage(w, out, next)
	}
}

// handleGetWebhookDelivery returns one delivery and its append-only attempt log.
func handleGetWebhookDelivery(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		delivery, attempts, err := ownedWebhookDelivery(r.Context(), d, r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toWebhookDeliveryDetailDTO(delivery, attempts))
	}
}

func handleListWebhookEndpoints(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		endpoints, err := d.Reader.ListWebhookEndpoints(r.Context(), NamespaceOf(r))
		if err != nil {
			WriteError(w, err)
			return
		}
		out := make([]webhookEndpointDTO, 0, len(endpoints))
		for _, e := range endpoints {
			out = append(out, toWebhookEndpointDTO(e))
		}
		WritePage(w, out, "")
	}
}

func handleGetWebhookEndpoint(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ep, err := ownedWebhookEndpoint(r.Context(), d, r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toWebhookEndpointDTO(ep))
	}
}

// deliveryCursor is the opaque keyset token: the prior page's last (created_at, id).
type deliveryCursor struct {
	V  string `json:"v"`
	ID string `json:"id"`
}

func encodeDeliveryCursor(createdAt time.Time, id string) string {
	b, err := json.Marshal(deliveryCursor{V: createdAt.UTC().Format(time.RFC3339Nano), ID: id})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeDeliveryCursor reads a cursor; "" is the first page and anything this listener did
// not issue is errCursorInvalid.
func decodeDeliveryCursor(token string) (time.Time, string, error) {
	if token == "" {
		return time.Time{}, "", nil
	}
	var c deliveryCursor
	if !DecodeCursor(token, &c) || c.ID == "" {
		return time.Time{}, "", ErrCursorInvalid
	}
	at, err := time.Parse(time.RFC3339Nano, c.V)
	if err != nil {
		return time.Time{}, "", ErrCursorInvalid
	}
	return at, c.ID, nil
}

type webhookEndpointCreateRequest struct {
	Name       string                    `json:"name"`
	App        string                    `json:"app"`
	URL        string                    `json:"url"`
	EventTypes []domain.WebhookEventType `json:"eventTypes"`
	Secret     string                    `json:"secret"`
	DedupeID   string                    `json:"dedupeId,omitempty"`
}

// webhookEndpointUpdateRequest is a partial edit: omitted fields stay as-is. EventTypes
// is a pointer-to-slice so "set to empty" is distinguishable from "leave alone".
// RotateOverlapHours, with RotateSecret only, is how long the replaced secret keeps
// signing; omitted takes the engine's default.
type webhookEndpointUpdateRequest struct {
	Name               *string                    `json:"name"`
	App                *string                    `json:"app"`
	URL                *string                    `json:"url"`
	EventTypes         *[]domain.WebhookEventType `json:"eventTypes"`
	Enabled            *bool                      `json:"enabled"`
	RotateSecret       bool                       `json:"rotateSecret"`
	RotateOverlapHours *int                       `json:"rotateOverlapHours"`
	DedupeID           string                     `json:"dedupeId,omitempty"`
}

var maxRotationOverlapHours = int(domain.WebhookMaxRotationOverlap / time.Hour)

func (req webhookEndpointUpdateRequest) rotateOverlap() (*time.Duration, error) {
	if req.RotateOverlapHours == nil {
		return nil, nil
	}
	if !req.RotateSecret {
		return nil, Unprocessable("rotateOverlapHours is taken only with rotateSecret.")
	}
	hours := *req.RotateOverlapHours
	if hours < 0 || hours > maxRotationOverlapHours {
		return nil, Unprocessable(fmt.Sprintf("rotateOverlapHours must be 0 to %d.", maxRotationOverlapHours))
	}
	overlap := time.Duration(hours) * time.Hour
	return &overlap, nil
}

// webhookEndpointWithSecretDTO is an endpoint plus a secret shown exactly once (on
// create, or on a rotate). The secret is sealed at rest and never returned again.
type webhookEndpointWithSecretDTO struct {
	webhookEndpointDTO
	Secret string `json:"secret,omitempty"`
}

func handleCreateWebhookEndpoint(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req webhookEndpointCreateRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if err := validateDedupeID(req.DedupeID); err != nil {
			WriteError(w, err)
			return
		}
		e, secret, err := d.WebhookConfig.CreateEndpoint(r.Context(), NamespaceOf(r), webhookcfg.EndpointInput{
			Name: req.Name, App: req.App, URL: req.URL, EventTypes: req.EventTypes, Secret: req.Secret, DedupeID: req.DedupeID,
		})
		if err != nil {
			writeWebhookWriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusCreated, webhookEndpointWithSecretDTO{webhookEndpointDTO: toWebhookEndpointDTO(e), Secret: secret})
	}
}

func handleUpdateWebhookEndpoint(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req webhookEndpointUpdateRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if err := validateDedupeID(req.DedupeID); err != nil {
			WriteError(w, err)
			return
		}
		overlap, err := req.rotateOverlap()
		if err != nil {
			WriteError(w, err)
			return
		}
		patch := webhookcfg.EndpointPatch{
			Name: req.Name, App: req.App, URL: req.URL, EventTypes: req.EventTypes, Enabled: req.Enabled,
			RotateSecret: req.RotateSecret, RotateOverlap: overlap, DedupeID: req.DedupeID,
		}
		e, secret, err := d.WebhookConfig.UpdateEndpoint(r.Context(), NamespaceOf(r), r.PathValue("id"), patch)
		if err != nil {
			writeWebhookWriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, webhookEndpointWithSecretDTO{webhookEndpointDTO: toWebhookEndpointDTO(e), Secret: secret})
	}
}

func handleDeleteWebhookEndpoint(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := d.WebhookConfig.DeleteEndpoint(r.Context(), NamespaceOf(r), r.PathValue("id")); err != nil {
			WriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type webhookTestSendDTO struct {
	DeliveryID string `json:"deliveryId"`
}

// dedupeOnlyRequest is the optional body of a write that takes nothing else.
type dedupeOnlyRequest struct {
	DedupeID string `json:"dedupeId,omitempty"`
}

func readDedupeOnly(w http.ResponseWriter, r *http.Request) (string, bool) {
	var req dedupeOnlyRequest
	if err := readJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeProblem(w, codeBadRequest, "The request body is not valid JSON for this route.")
		return "", false
	}
	if err := validateDedupeID(req.DedupeID); err != nil {
		WriteError(w, err)
		return "", false
	}
	return req.DedupeID, true
}

func writeWebhookWriteError(w http.ResponseWriter, err error) {
	if errors.Is(err, webhookcfg.ErrDeduped) {
		writeDeduped(w)
		return
	}
	WriteError(w, err)
}

func handleTestWebhookEndpoint(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		dedupeID, ok := readDedupeOnly(w, r)
		if !ok {
			return
		}
		delivery, err := d.WebhookConfig.SendTest(r.Context(), NamespaceOf(r), r.PathValue("id"), dedupeID)
		if err != nil {
			writeWebhookWriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusAccepted, webhookTestSendDTO{DeliveryID: delivery.ID})
	}
}

func handleRedeliverWebhookDelivery(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		dedupeID, ok := readDedupeOnly(w, r)
		if !ok {
			return
		}
		if err := d.WebhookConfig.RedeliverDelivery(r.Context(), NamespaceOf(r), r.PathValue("id"), dedupeID); err != nil {
			writeWebhookWriteError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// defaultStatsWindow bounds the endpoint-stats aggregation when the caller omits ?since=,
// so a bare request cannot scan the namespace's whole delivery history.
const defaultStatsWindow = 30 * 24 * time.Hour

func handleWebhookEndpointStats(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		since := parseSince(r.URL.Query().Get("since"))
		if since.IsZero() {
			since = d.Now().Add(-defaultStatsWindow)
		}
		stats, err := d.Reader.WebhookEndpointStats(r.Context(), NamespaceOf(r), since)
		if err != nil {
			WriteError(w, err)
			return
		}
		out := make([]webhookEndpointStatsDTO, 0, len(stats))
		for _, s := range stats {
			out = append(out, toWebhookEndpointStatsDTO(s))
		}
		WriteJSON(w, http.StatusOK, out)
	}
}
