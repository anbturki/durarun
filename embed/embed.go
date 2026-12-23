// Package embed builds and runs the durable engine inside another Go program. The
// embedding surface (embed, domain, protocol, enginetest) may change before 1.0.
package embed

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/anbturki/durarun/domain"
)

// Options is what an embedder builds the engine from. Callers, Admission, Reserved,
// ModelRefs and Residents are required: the engine refuses to start without them.
type Options struct {
	// Settings start from ConfigFromEnv or ConfigFromEnvPrefix, which fill every default;
	// Start refuses the settings the durarun binary refuses.
	Settings Config
	Log      *slog.Logger
	// Callers names who calls the internal listener.
	Callers Callers
	// Admission decides which runners may open a connection.
	Admission Admission
	// Reserved, ModelRefs and Residents are the embedder's rules on the apps it reserves.
	Reserved  domain.ReservedApps
	ModelRefs domain.ModelRefCheck
	Residents domain.ResidentRunners
	// OwnTables are the embedder's tables in the engine's schema.
	OwnTables []string
	// Stores builds the state the engine runs on over the embedder's own schema; nil runs
	// on the one database at Settings.DatabaseURL, its run schema installed at start.
	Stores func(Base) (Stores, error)
	// Schema bounds and serialises that install; its zero value takes DefaultSchemaSettings.
	Schema SchemaSettings
	// WrapTokens routes wait-token issue and completion; nil uses the engine's own.
	WrapTokens func(*WaitTokens) Tokens
	// Runners are runner kinds beside connect and serve, each reached under its prefix.
	Runners []RoutedRunner
	// InvokeKeyPrefix starts the info of every derived invoke key.
	InvokeKeyPrefix string
	// MetricsGatherer, when set, is served at GET /metrics on the internal listener.
	MetricsGatherer prometheus.Gatherer
	// Routes are the embedder's routes on the internal listener.
	Routes func(Built) Routes
	// Loops are the embedder's background loops, run beside the engine's.
	Loops func(context.Context, Built) ([]Loop, error)
}

// Loop is one background loop; Run returns when its context ends.
type Loop interface{ Run(context.Context) }

// Base is what Options.Stores builds on: the engine's own store and the options every
// store the engine runs on takes.
type Base struct {
	Engine       *EngineStore
	Clock        domain.Clock
	Log          *slog.Logger
	Cipher       *Cipher
	StoreOptions []StoreOption
}

// Stores is the state the engine runs on. NewWork is the store new work enters through;
// nil is State. Close releases what Options.Stores opened.
type Stores struct {
	State   Store
	NewWork Store
	Close   func()
}

// Routes are the embedder's routes: Namespace under a caller's namespace, Unscoped beside them.
type Routes struct {
	Namespace []Route
	Unscoped  []Route
}

// Built is the composed engine an embedder's routes and loops reach.
type Built struct {
	Settings   Config
	Clock      domain.Clock
	Log        *slog.Logger
	Store      Store
	Queue      domain.QueueAdapter
	Registrar  *Registrar
	Schedules  *Schedules
	WaitTokens *WaitTokens
	Server     ServerDeps
	Sweeps     Sweeps
	Recover    func(context.Context) error
}

// Sweep is one of the engine's timed passes: Floor is the shortest gap between passes,
// Every the fixed period of a sampled one.
type Sweep struct {
	Pass  func(context.Context)
	Floor time.Duration
	Every time.Duration
}

// Sweeps are the engine's timed passes, which an embedder drives on its own wakes.
type Sweeps struct {
	LeaseExpiry, Cron, Schedule, Debounce, Batch, WebhookDelivery, Dedupe, Retention, StateBytes Sweep
}

// Engine is the running engine: one handler per listener, and Close to stop it.
type Engine struct {
	Internal http.Handler
	Connect  http.Handler
	Close    func()
}

var errRequired = errors.New("embed: Callers, Admission, Reserved, ModelRefs and Residents are required")

var errRevokedKeyTTL = errors.New("embed: Settings.RevokedKeyTTL is required")

func (o Options) validate() error {
	if o.Callers == nil || o.Admission == nil || o.Reserved == nil || o.ModelRefs == nil || o.Residents == nil {
		return errRequired
	}
	if o.Settings.RevokedKeyTTL <= 0 {
		return errRevokedKeyTTL
	}
	return errors.Join(o.Settings.Validate(), o.Settings.ValidateEngine())
}
