// Package config loads engine configuration from environment variables.
package config

import (
	"crypto/rand"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/anbturki/durarun/domain"
)

// EnvSecretKey is the hex-encoded 32-byte key that seals stored secrets at rest
// (webhook signing secrets and any future sealed field). See Config.SecretKey.
const EnvSecretKey = Prefix + "SECRET_KEY"

// Config holds all runtime configuration for the engine.
type Config struct {
	// env names the variables the configuration was read from.
	env  source
	Addr string
	// RevokedKeyTTL is how long a runner key closed for revocation stays refused: the
	// longest a credential issued for it can be honoured. The embedder sets it; required.
	RevokedKeyTTL time.Duration
	DatabaseURL   string
	RedisURL      string
	// RedisBlockMs caps how long the Redis queue's drain loop blocks before it
	// re-checks the schedule. It is the missed-signal safety net, not a busy poll:
	// an enqueue signals the loop over Redis and near-future items ride a precise
	// timer, so this only bounds worst-case latency when a wake signal is lost.
	// Redis blocking pops take a whole-second timeout, so a sub-second value is
	// truncated to 1s by the client - 1000 is the practical floor.
	RedisBlockMs int
	// QueueKind, LimiterKind and TelemetryKind pick each full port's adapter
	// (EnvQueueKind, EnvLimiterKind, EnvTelemetryKind); see adapters.go for the default.
	QueueKind     domain.QueueKind
	LimiterKind   domain.LimiterKind
	TelemetryKind domain.TelemetryKind
	EngineID      string
	LeaseMs       int64
	// SchedulerWorkers bounds how many runs the scheduler drives concurrently. The
	// single-writer lease is per-run, so distinct runs execute in parallel safely;
	// this caps that parallelism to stay within the DB connection pool. 1 is serial
	// (the legacy behaviour); non-positive is clamped to 1 by SchedulerWorkerCount.
	SchedulerWorkers int
	InvokeTimeout    time.Duration
	ShutdownTimeout  time.Duration
	// RunnerStaleTTL is how long an HTTP runner endpoint stays trusted
	// after its last heartbeat before it ages out of anycast and shows as not live.
	RunnerStaleTTL time.Duration
	// NoRunnerRetryDelay is how long a run parks between re-checks while no live runner
	// is registered for its workflow; NoRunnerMaxWait bounds that wait before the run
	// fails terminally. The max wait must comfortably exceed RunnerStaleTTL and the
	// SDK's heartbeat, so a rolling deploy or a scale-from-zero self-heals rather than
	// failing runs that were only briefly runner-less.
	NoRunnerRetryDelay time.Duration
	NoRunnerMaxWait    time.Duration
	// SigningSecret enables the engine-to-runner HMAC; its fallback lets the
	// secret rotate without downtime.
	SigningSecret         string
	SigningSecretFallback string
	// SigningSecretErr is why the signing secret could not be read.
	SigningSecretErr error
	// Listeners bound the listeners' requests; EngineSettingsErr is why a setting was out
	// of bounds.
	Listeners         EngineListenerTimeouts
	EngineSettingsErr error
	// ScheduleStartGrace holds the first schedule sweep after a start.
	ScheduleStartGrace time.Duration
	// SchedulerNamespaceShare is the most of the scheduler's workers one namespace holds
	// while another namespace has due work.
	SchedulerNamespaceShare float64
	// SecretKey is the hex-encoded 32-byte key that seals stored secrets at rest. Empty
	// disables the features that need sealing; a present-but-not-32-byte key is a fatal
	// misconfiguration.
	SecretKey string
	// SecretKeyErr is why SecretKey could not be read (both forms set, an unreadable file).
	SecretKeyErr error
	// Webhooks bound outbound delivery; Webhooks.AllowCIDRs re-permits otherwise-blocked
	// egress ranges (loopback/private/link-local) for the SSRF guard, empty denies them
	// all. WebhookSettingsErr is why a setting was out of bounds.
	Webhooks           WebhookSettings
	WebhookSettingsErr error
	// RetentionMaxAgeDays bounds how long terminal runs and event-log rows are
	// kept; 0 (the default) disables retention and keeps everything forever.
	// RetentionSweepInterval is how often the purge runs.
	RetentionMaxAgeDays    int
	RetentionSweepInterval time.Duration
	// EventLookback bounds how far before a waitForEvent park the engine looks back
	// in the event log for an already-arrived matching event, closing the
	// dispatch-then-park race. The run's own start is the other, always-applied
	// lower bound. 0 takes domain.DefaultEventLookbackWindow.
	EventLookback time.Duration
	// StateBytesSampleInterval is how often each namespace's journal bytes are sampled for
	// workflows.state_byte_hours; 0 takes the sampler's default.
	StateBytesSampleInterval time.Duration
	// ReaperSweepInterval is how often the stuck-run reaper re-enqueues non-terminal
	// runs whose lease has expired (an engine died mid-run without releasing it), so a
	// crash-orphaned run recovers within one interval of its lease lapsing.
	ReaperSweepInterval time.Duration
	// RedactKeys extends the default log-field redaction denylist (comma-separated
	// key names, case-insensitive); empty keeps just the built-in keys.
	RedactKeys string
	// StreamPollMs is the DB-tail cadence for the per-run SSE stream; the latency
	// floor for a frame to reach a watcher.
	StreamPollMs int
	// TransitionMaxLookback bounds how far back ?since may resume the namespace-wide
	// transition stream (watchAll/watchFiltered/watchTransitions); a since older than
	// now minus this is clamped to the bound rather than honored, and the clamp is
	// signaled to the client (a cursor_clamped frame) instead of silently truncated.
	// 0 takes domain.DefaultTransitionMaxLookback.
	TransitionMaxLookback time.Duration
	// OTel* configure OpenTelemetry trace export. OTelEnabled gates the whole
	// feature; when off the engine installs no tracer and every span is a no-op.
	OTelEnabled     bool
	OTelEndpoint    string
	OTelProtocol    string
	OTelServiceName string
	OTelSampleRatio float64
	// OTelMetricsEnabled gates OTLP metric push (reusing OTelEndpoint/Protocol/
	// ServiceName); MetricsPrometheusEnabled gates the GET /metrics scrape route.
	// Both are independent of trace export and off by default.
	OTelMetricsEnabled       bool
	MetricsPrometheusEnabled bool
	OTelMetricsInterval      time.Duration
}

const (
	OTelProtocolGRPC = "grpc"
	OTelProtocolHTTP = "http"
)

var OTelProtocols = []string{OTelProtocolGRPC, OTelProtocolHTTP}

// ValidOTelProtocol reports whether p is a supported OTLP transport.
func ValidOTelProtocol(p string) bool {
	for _, v := range OTelProtocols {
		if p == v {
			return true
		}
	}
	return false
}

const (
	EnvDatabaseURL = Prefix + "DATABASE_URL"
	EnvLeaseMs     = Prefix + "LEASE_MS"
)

// FromEnv reads configuration from the engine's own variables, applying defaults for
// unset ones.
func FromEnv() Config { return FromEnvPrefix(Prefix) }

// FromEnvPrefix reads configuration from the variables named under prefix in place of
// Prefix, for a binary that embeds the engine under its own names.
func FromEnvPrefix(prefix string) Config {
	src := source{prefix: prefix}
	c := engineTuningFromEnv(src)
	c.env = src
	engine, engineSettingsErr := engineSettingsFromEnv(src)
	c.Listeners, c.ScheduleStartGrace, c.EngineSettingsErr = engine.listeners, engine.scheduleStartGrace, engineSettingsErr
	c.Webhooks, c.WebhookSettingsErr = webhookSettingsFromEnv(src)
	c.SecretKey, c.SecretKeyErr = secretKeyFromEnv(src)
	c.SigningSecret, c.SigningSecretErr = signingSecretFromEnv(src, c.SigningSecret)
	return c
}

// engineTuningFromEnv is every plain setting of the binary, a default for each unset one.
func engineTuningFromEnv(src source) Config {
	redisURL := src.getenv(EnvRedisURL)
	return Config{
		Addr:                    src.getenvDefault(EnvEngineAddr, defaultEngineAddr),
		SchedulerNamespaceShare: schedulerNamespaceShareFromEnv(src),
		DatabaseURL:             src.getenv(EnvDatabaseURL),
		RedisURL:                redisURL,
		RedisBlockMs:            src.getenvInt(Prefix+"REDIS_BLOCK_MS", 1_000),
		QueueKind:               kindFromEnv(src, EnvQueueKind, redisURL, domain.QueueKindRedis, domain.QueueKindInProcess),
		LimiterKind:             kindFromEnv(src, EnvLimiterKind, redisURL, domain.LimiterKindRedis, domain.LimiterKindInProcess),
		TelemetryKind:           kindFromEnv(src, EnvTelemetryKind, redisURL, domain.TelemetryKindRedis, domain.TelemetryKindInProcess),
		EngineID:                src.getenvDefault(Prefix+"ENGINE_ID", defaultEngineID()),
		SchedulerWorkers:        src.getenvInt(Prefix+"SCHEDULER_WORKERS", defaultSchedulerWorkers),
		// Must exceed InvokeTimeout to prevent a peer from re-claiming mid-invoke.
		LeaseMs:                  int64(src.getenvInt(EnvLeaseMs, 60_000)),
		InvokeTimeout:            time.Duration(src.getenvInt(Prefix+"INVOKE_TIMEOUT_MS", 30_000)) * time.Millisecond,
		ShutdownTimeout:          time.Duration(src.getenvInt(Prefix+"SHUTDOWN_TIMEOUT_MS", 30_000)) * time.Millisecond,
		RunnerStaleTTL:           time.Duration(src.getenvInt(Prefix+"RUNNER_STALE_TTL_MS", 90_000)) * time.Millisecond,
		NoRunnerRetryDelay:       time.Duration(src.getenvInt(Prefix+"NO_RUNNER_RETRY_MS", 1_000)) * time.Millisecond,
		NoRunnerMaxWait:          time.Duration(src.getenvInt(Prefix+"NO_RUNNER_MAX_WAIT_MS", 300_000)) * time.Millisecond,
		SigningSecret:            src.getenv(EnvSigningKey),
		SigningSecretFallback:    src.getenv(Prefix + "SIGNING_KEY_FALLBACK"),
		RetentionMaxAgeDays:      src.getenvInt(Prefix+"RETENTION_MAX_AGE_DAYS", 0),
		RetentionSweepInterval:   time.Duration(src.getenvInt(Prefix+"RETENTION_SWEEP_INTERVAL_MS", 3_600_000)) * time.Millisecond,
		EventLookback:            time.Duration(src.getenvInt(Prefix+"WAIT_EVENT_LOOKBACK_MS", 60_000)) * time.Millisecond,
		ReaperSweepInterval:      time.Duration(src.getenvInt(Prefix+"REAPER_SWEEP_MS", 30_000)) * time.Millisecond,
		StateBytesSampleInterval: time.Duration(src.getenvInt(Prefix+"STATE_BYTES_SAMPLE_INTERVAL_MS", 900_000)) * time.Millisecond,
		RedactKeys:               src.getenv(Prefix + "REDACT_KEYS"),
		StreamPollMs:             src.getenvInt(Prefix+"STREAM_POLL_MS", 500),
		TransitionMaxLookback:    time.Duration(src.getenvInt(Prefix+"TRANSITION_MAX_LOOKBACK_MS", defaultTransitionMaxLookbackMs)) * time.Millisecond,
		OTelEnabled:              src.getenvBool(Prefix + "OTEL_ENABLED"),
		OTelEndpoint:             src.getenv(Prefix + "OTEL_ENDPOINT"),
		OTelProtocol:             src.getenvDefault(Prefix+"OTEL_PROTOCOL", OTelProtocolGRPC),
		OTelServiceName:          src.getenvDefault(Prefix+"OTEL_SERVICE_NAME", "durarun"),
		OTelSampleRatio:          src.getenvFloat(Prefix+"OTEL_SAMPLE_RATIO", 1.0),
		OTelMetricsEnabled:       src.getenvBool(Prefix + "OTEL_METRICS_ENABLED"),
		MetricsPrometheusEnabled: src.getenvBool(Prefix + "METRICS_PROMETHEUS_ENABLED"),
		OTelMetricsInterval:      time.Duration(src.getenvInt(Prefix+"OTEL_METRICS_INTERVAL_MS", 30_000)) * time.Millisecond,
	}
}

// defaultSchedulerWorkers is the run-processing concurrency when
// DURARUN_SCHEDULER_WORKERS is unset. Sized to stay comfortably under the Postgres
// pool (pgMaxOpenConns) while leaving connections for HTTP handlers and sweepers.
const defaultSchedulerWorkers = 8

// SchedulerWorkerCount is the effective scheduler pool size, floored at 1 so a
// zero or negative override falls back to serial processing rather than stalling.
func (c Config) SchedulerWorkerCount() int {
	if c.SchedulerWorkers < 1 {
		return 1
	}
	return c.SchedulerWorkers
}

// defaultTransitionMaxLookbackMs mirrors domain.DefaultTransitionMaxLookback (24h) in
// milliseconds.
const defaultTransitionMaxLookbackMs = 24 * 60 * 60 * 1000

// RetentionMaxAge is the install's ceiling on every namespace's retention; 0 sets none.
func (c Config) RetentionMaxAge() time.Duration {
	return time.Duration(c.RetentionMaxAgeDays) * 24 * time.Hour
}

// LeaseRenewInterval is how often an in-flight run's lease is renewed: a third of
// the lease, so a single missed renewal still lands before expiry. Floored at 1s.
func (c Config) LeaseRenewInterval() time.Duration {
	if d := time.Duration(c.LeaseMs/3) * time.Millisecond; d > time.Second {
		return d
	}
	return time.Second
}

// defaultEngineID is unique per process, and has to be. EngineID is the run lease's owner,
// and the claim predicate treats a lease already held by the same owner as re-entrant
// (`leased_by = ?`), which is what lets one engine resume its own work after a restart.
// Two instances answering to one id would each satisfy that clause for the other's live
// lease, so both could drive the same run at once. Identity per process rather than per
// deployment is what keeps that clause honest; an id left behind by a stopped instance
// costs nothing, because a lease it abandoned is reclaimed the moment it expires.
func defaultEngineID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "engine"
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	return fmt.Sprintf("%s-%x", host, suffix)
}

func (src source) getenvDefault(name, fallback string) string {
	if v := src.getenv(name); v != "" {
		return v
	}
	return fallback
}

func (src source) getenvInt(name string, fallback int) int {
	if v := src.getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func (src source) getenvBool(name string) bool {
	v := src.getenv(name)
	return v == "1" || v == "true"
}

func (src source) getenvFloat(name string, fallback float64) float64 {
	if v := src.getenv(name); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n >= 0 {
			return n
		}
	}
	return fallback
}
