package embed

import (
	"context"
	"net/http"
	"time"

	"github.com/anbturki/durarun/internal/adapter/connectgw"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/adapter/invokekeys"
	"github.com/anbturki/durarun/internal/adapter/runschema"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/waittokens"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/internal/config"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/internal/secretbox"
)

type (
	Namespaces       = httpserver.Namespaces
	ProbeLog         = httpserver.ProbeLog
	SchemaSettings   = runschema.Settings
	LiveWaitToken    = sqlstore.LiveWaitToken
	Statements       = sqlstore.Statements
	TimedWork        = sqlstore.TimedWork
	IngestResult     = ingest.Result
	WaitTokenRef     = waittokens.Ref
	WebhookURLPolicy = webhookcfg.URLPolicy
	ListenerTimeouts = config.EngineListenerTimeouts
	EgressPolicy     = egress.Policy
	// Cached is a value fetched at most once per its time to live.
	Cached[T any] = httpserver.Cached[T]
)

const (
	ConnectPath           = connectgw.ConnectPath
	DefaultCronTimezone   = httpserver.DefaultCronTimezone
	MaxEventsPerRequest   = httpserver.MaxEventsPerRequest
	NotReadyStatus        = httpserver.NotReadyStatus
	PublicReadinessTTL    = httpserver.PublicReadinessTTL
	ReadinessPath         = httpserver.ReadinessPath
	ReadyStatus           = httpserver.ReadyStatus
	InvokeSignatureHeader = signing.SignatureHeader
	DefaultSchema         = sqlstore.DefaultSchema
	RunSchema             = sqlstore.RunSchema
	TimedBatch            = sqlstore.TimedBatch
	TimedCron             = sqlstore.TimedCron
	TimedDebounce         = sqlstore.TimedDebounce
	TimedDedupe           = sqlstore.TimedDedupe
	TimedLeaseExpiry      = sqlstore.TimedLeaseExpiry
	TimedRun              = sqlstore.TimedRun
	TimedSchedule         = sqlstore.TimedSchedule
	TimedWebhookDelivery  = sqlstore.TimedWebhookDelivery
	OTelProtocolHTTP      = config.OTelProtocolHTTP
	CipherKeyLen          = secretbox.KeyLen
)

var (
	DecodeBody            = httpserver.DecodeBody
	DecodeCursor          = httpserver.DecodeCursor
	EncodeCursor          = httpserver.EncodeCursor
	ErrCursorInvalid      = httpserver.ErrCursorInvalid
	NamespaceOf           = httpserver.NamespaceOf
	NewProbeLog           = httpserver.NewProbeLog
	ParseLimit            = httpserver.ParseLimit
	RefusePayloadIn       = httpserver.RefusePayloadIn
	RefuseSuspendedIn     = httpserver.RefuseSuspendedIn
	StartReservedRun      = httpserver.StartReservedRun
	Unprocessable         = httpserver.Unprocessable
	WriteError            = httpserver.WriteError
	WriteJSON             = httpserver.WriteJSON
	WriteProblem          = httpserver.WriteProblem
	WriteToken            = httpserver.WriteToken
	NewDerivedInvokeKeys  = invokekeys.NewDerived
	ErrSchemaBusy         = runschema.ErrBusy
	ErrSchemaUpgrading    = runschema.ErrUpgrading
	ErrSchemaForeignOwner = runschema.ErrForeignOwner
	SchemaHead            = runschema.Head
	InstallSchema         = runschema.Install
	KnownSchemaVersion    = runschema.KnownVersion
	NewInvokeSigner       = signing.NewInvokeSigner
	OpenPostgres          = sqlstore.OpenPostgres
	OpenRunStore          = sqlstore.OpenRunStore
	WithOwnTables         = sqlstore.WithOwnTables
	WithReservedApps      = sqlstore.WithReservedApps
	WithResidentRunners   = sqlstore.WithResidentRunners
	WithSchema            = sqlstore.WithSchema
	ErrCron               = schedules.ErrCron
	ErrTimezone           = schedules.ErrTimezone
	ScheduleExpression    = schedules.Expression
	WebhookURLRefusalOf   = webhookcfg.URLRefusalOf
	ConfigFromEnv         = config.FromEnv
	ConfigFromEnvPrefix   = config.FromEnvPrefix
	OTelProtocols         = config.OTelProtocols
	ValidOTelProtocol     = config.ValidOTelProtocol
	NewEgressPolicy       = egress.NewPolicy
	NewCipher             = secretbox.New
	DefaultSchemaSettings = runschema.DefaultSettings
)

// NewCached fetches with fetch at most once per ttl.
func NewCached[T any](ttl time.Duration, now func() time.Time, fetch func(context.Context) T) *Cached[T] {
	return httpserver.NewCached(ttl, now, fetch)
}

// WritePage answers one page of a list in the engine's list envelope.
func WritePage[T any](w http.ResponseWriter, data []T, next string) {
	httpserver.WritePage(w, data, next)
}
