package fake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/redact"
)

// StateStore is an in-memory domain.StateStore that passes the same contract as the
// Postgres store (storetest.RunStateStoreContract). One mutex makes every method one
// transaction: a method checks everything that could refuse it before it writes, so a
// refusal leaves nothing behind, the way a rolled-back transaction does.
type StateStore struct {
	mu       sync.Mutex
	clock    domain.Clock
	redactor *redact.Fields
	cron     domain.CronParser
	reserved domain.ReservedApps

	namespaces       map[string]domain.Namespace
	apps             map[appKey]domain.App
	runs             map[string]*runRow
	steps            map[string]*stepRow
	approvals        map[string]*approvalRow
	workflows        map[workflowKey]*workflowRow
	triggers         map[string]*triggerRow
	events           map[string]*eventRow
	controlActions   map[string]domain.ControlAction
	debounces        map[debounceKey]domain.DebouncePending
	batches          []batchRow
	dedupes          map[dedupeKey]time.Time
	sources          map[string]domain.WebhookSource
	endpoints        map[string]*endpointRow
	deliveries       map[string]*deliveryRow
	attempts         map[string]*attemptRow
	sourceDeliveries map[string]domain.WebhookSourceDelivery
	sourceAttempts   map[string]domain.WebhookSourceDeliveryAttempt
}

var _ domain.StateStore = (*StateStore)(nil)

// StateStoreOption configures a StateStore at construction.
type StateStoreOption func(*StateStore)

// WithNamespaces adds namespaces beside the default one, each created at the clock's
// current instant with its id as slug.
func WithNamespaces(ids ...string) StateStoreOption {
	return func(s *StateStore) {
		now := pgTime(s.clock.Now())
		for _, id := range ids {
			s.namespaces[id] = domain.Namespace{ID: id, Slug: id, CreatedAt: now, UpdatedAt: now}
		}
	}
}

// WithRedactKeys extends the log-field redaction denylist, as sqlstore.WithRedactKeys does.
func WithRedactKeys(csv string) StateStoreOption {
	return func(s *StateStore) { s.redactor = redact.NewFields(csv) }
}

// NewStateStore returns an empty store holding the default namespace, leaving reserved's
// apps out as sqlstore does.
func NewStateStore(clk domain.Clock, reserved domain.ReservedApps, opts ...StateStoreOption) *StateStore {
	now := pgTime(clk.Now())
	s := &StateStore{
		clock:    clk,
		reserved: reserved,
		redactor: redact.NewFields(""),
		cron:     cronparse.New(),
		namespaces: map[string]domain.Namespace{
			domain.DefaultNamespaceID: {ID: domain.DefaultNamespaceID, Slug: domain.DefaultNamespaceID, CreatedAt: now, UpdatedAt: now},
		},
		apps:             map[appKey]domain.App{},
		runs:             map[string]*runRow{},
		steps:            map[string]*stepRow{},
		approvals:        map[string]*approvalRow{},
		workflows:        map[workflowKey]*workflowRow{},
		triggers:         map[string]*triggerRow{},
		events:           map[string]*eventRow{},
		controlActions:   map[string]domain.ControlAction{},
		debounces:        map[debounceKey]domain.DebouncePending{},
		dedupes:          map[dedupeKey]time.Time{},
		sources:          map[string]domain.WebhookSource{},
		endpoints:        map[string]*endpointRow{},
		deliveries:       map[string]*deliveryRow{},
		attempts:         map[string]*attemptRow{},
		sourceDeliveries: map[string]domain.WebhookSourceDelivery{},
		sourceAttempts:   map[string]domain.WebhookSourceDeliveryAttempt{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Errors standing in for the constraint violations Postgres raises. Callers only ever
// see them as an error, as they would a driver error.
var (
	errDuplicateKey   = errors.New("fake store: duplicate key")
	errMissingParent  = errors.New("fake store: foreign key violation")
	errNullColumn     = errors.New("fake store: null value in a NOT NULL column")
	errInvalidJSON    = errors.New("fake store: invalid JSON")
	errNegativeLimit  = errors.New("fake store: LIMIT must not be negative")
	errNoRowsReturned = errors.New("fake store: no rows in result set")
)

func requireNamespace(namespaceID string) error {
	if namespaceID == "" {
		return domain.ErrNamespaceRequired
	}
	return nil
}

func (s *StateStore) now() time.Time { return pgTime(s.clock.Now()) }

// pgTime is a timestamptz as stored: microsecond precision, read back in UTC.
func pgTime(t time.Time) time.Time { return t.Truncate(time.Microsecond).UTC() }

func pgTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := pgTime(*t)
	return &v
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

// jsonColumn is a value bound for a jsonb column: empty is NULL, anything else must be
// valid JSON, as Postgres refuses it otherwise.
func jsonColumn(raw []byte) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, errInvalidJSON
	}
	return bytes.Clone(raw), nil
}

func cloneJSON(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	return bytes.Clone(raw)
}

// elapsedMs mirrors CAST(EXTRACT(EPOCH FROM (now - started_at)) * 1000 AS BIGINT):
// NULL without a start, otherwise the milliseconds rounded half away from zero.
func elapsedMs(started *time.Time, now time.Time) *int64 {
	if started == nil {
		return nil
	}
	ms := int64(math.Round(float64(now.Sub(*started)) / float64(time.Millisecond)))
	return &ms
}

// clampLimit mirrors sqlstore's: unset takes def, anything above max is capped.
func clampLimit(n, def, max int) int {
	switch {
	case n <= 0:
		return def
	case n > max:
		return max
	default:
		return n
	}
}

func limitRows[T any](rows []T, limit int) []T {
	if limit < len(rows) {
		return rows[:limit]
	}
	return rows
}

func sortedKeys[K comparable, V any](m map[K]V, less func(a, b K) int) []K {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, less)
	return keys
}

func wrap(op string, err error) error { return fmt.Errorf("%s: %w", op, err) }

type appKey struct{ namespaceID, name string }

func (s *StateStore) UpsertApp(_ context.Context, app domain.App) error {
	if err := requireNamespace(app.NamespaceID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.namespaces[app.NamespaceID]; !ok {
		return wrap("upsert app", errMissingParent)
	}
	now := s.now()
	key := appKey{app.NamespaceID, app.Name}
	stored, ok := s.apps[key]
	if !ok {
		stored = domain.App{NamespaceID: app.NamespaceID, Name: app.Name, CreatedAt: now}
	}
	stored.UpdatedAt = now
	s.apps[key] = stored
	return nil
}

func (s *StateStore) ListApps(_ context.Context, namespaceID string) ([]domain.App, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []domain.App
	for _, a := range s.apps {
		if a.NamespaceID == namespaceID {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b domain.App) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (s *StateStore) NamespaceSuspended(_ context.Context, namespaceID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ns, ok := s.namespaces[namespaceID]
	return ok && ns.SuspendedAt != nil, nil
}

func (s *StateStore) ListNamespaces(context.Context) ([]domain.Namespace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := sortedKeys(s.namespaces, strings.Compare)
	out := make([]domain.Namespace, len(ids))
	for i, id := range ids {
		out[i] = copyNamespace(s.namespaces[id])
	}
	return out, nil
}

func copyNamespace(ns domain.Namespace) domain.Namespace {
	ns.SuspendedAt = cloneTime(ns.SuspendedAt)
	return ns
}

func (s *StateStore) SetNamespaceSuspended(_ context.Context, namespaceID string, at *time.Time) (domain.Namespace, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ns, ok := s.namespaces[namespaceID]
	if !ok {
		return domain.Namespace{}, false, domain.ErrNamespaceNotFound
	}
	alreadyThere := (at == nil) == (ns.SuspendedAt == nil)
	if alreadyThere {
		return copyNamespace(ns), false, nil
	}
	ns.SuspendedAt = pgTimePtr(at)
	if at == nil {
		ns.SuspendReason = ""
	}
	ns.UpdatedAt = s.now()
	s.namespaces[namespaceID] = ns
	return copyNamespace(ns), true, nil
}

func (s *StateStore) SetNamespaceConcurrencyLimit(_ context.Context, namespaceID string, limit int) error {
	if limit < 0 {
		return domain.ErrInvalidConcurrencyLimit
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ns, ok := s.namespaces[namespaceID]
	if !ok {
		return domain.ErrNamespaceNotFound
	}
	ns.ConcurrencyLimit = limit
	ns.UpdatedAt = s.now()
	s.namespaces[namespaceID] = ns
	return nil
}

func (s *StateStore) NamespaceConcurrency(_ context.Context, namespaceID string) (domain.NamespaceConcurrency, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	c := domain.NamespaceConcurrency{Limit: s.namespaces[namespaceID].ConcurrencyLimit}
	for _, r := range s.runs {
		if r.run.NamespaceID == namespaceID && r.holdsLiveLease(now) {
			c.InUse++
		}
	}
	return c, nil
}
