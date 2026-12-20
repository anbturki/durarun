package config

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

// The engine role's listeners and key sets.
const (
	EnvEngineAddr                     = Prefix + "ENGINE_ADDR"
	EnvSchedulerNamespaceShare        = Prefix + "SCHEDULER_NAMESPACE_SHARE"
	EnvEngineReadHeaderTimeoutSeconds = Prefix + "ENGINE_READ_HEADER_TIMEOUT_SECONDS"
	EnvEngineReadTimeoutSeconds       = Prefix + "ENGINE_READ_TIMEOUT_SECONDS"
	EnvEngineWriteTimeoutSeconds      = Prefix + "ENGINE_WRITE_TIMEOUT_SECONDS"
	EnvEngineIdleTimeoutSeconds       = Prefix + "ENGINE_IDLE_TIMEOUT_SECONDS"
	// EnvScheduleStartGraceSeconds holds the first schedule sweep after a start so
	// workers reconnect before missed ticks are planned.
	EnvScheduleStartGraceSeconds = Prefix + "SCHEDULE_START_GRACE_SECONDS"
)

// EngineListenerTimeouts bound the internal listener's requests; the connect listener
// takes ReadHeader only, as each socket clears its own deadlines.
type EngineListenerTimeouts struct {
	ReadHeader time.Duration
	Read       time.Duration
	Write      time.Duration
	Idle       time.Duration
}

const (
	// defaultScheduleStartGrace outlasts the SDK's longest reconnect backoff (30 s, the
	// connect reconnect maxDelayMs).
	defaultScheduleStartGrace = 45 * time.Second
	// maxScheduleStartGraceSeconds stays below the minute a tick under missedFire skip
	// may run late (schedules.skipTolerance), so an on-time tick held by the grace still fires.
	maxScheduleStartGraceSeconds = 50
	// maxListenerTimeoutSeconds bounds each listener timeout at an hour.
	maxListenerTimeoutSeconds = 3600
)

var (
	scheduleStartGrace     = durationSetting{name: EnvScheduleStartGraceSeconds, unit: time.Second, least: 0, most: maxScheduleStartGraceSeconds, fallback: defaultScheduleStartGrace}
	engineListenerSettings = [...]durationSetting{
		{name: EnvEngineReadHeaderTimeoutSeconds, unit: time.Second, least: 1, most: maxListenerTimeoutSeconds, fallback: 10 * time.Second},
		{name: EnvEngineReadTimeoutSeconds, unit: time.Second, least: 1, most: maxListenerTimeoutSeconds, fallback: 30 * time.Second},
		{name: EnvEngineWriteTimeoutSeconds, unit: time.Second, least: 1, most: maxListenerTimeoutSeconds, fallback: 30 * time.Second},
		{name: EnvEngineIdleTimeoutSeconds, unit: time.Second, least: 1, most: maxListenerTimeoutSeconds, fallback: 120 * time.Second},
	}
)

// engineSettings are the engine's bounded settings.
type engineSettings struct {
	listeners          EngineListenerTimeouts
	scheduleStartGrace time.Duration
}

// engineSettingsFromEnv reads the engine's bounded settings; the error names every
// variable out of bounds, and the defaults stand in their place.
func engineSettingsFromEnv(src source) (engineSettings, error) {
	grace, err := scheduleStartGrace.read(src)
	problems := []error{err}
	var read [len(engineListenerSettings)]time.Duration
	for i, setting := range engineListenerSettings {
		read[i], err = setting.read(src)
		problems = append(problems, err)
	}
	timeouts := EngineListenerTimeouts{ReadHeader: read[0], Read: read[1], Write: read[2], Idle: read[3]}
	return engineSettings{listeners: timeouts, scheduleStartGrace: grace}, errors.Join(problems...)
}

const (
	defaultEngineAddr = ":4717"
	// defaultSchedulerNamespaceShare is the most of the scheduler's workers one namespace
	// holds while another has due work.
	defaultSchedulerNamespaceShare = 0.5
)

// schedulerNamespaceShareFromEnv reads the share strictly: a value that does not parse is
// NaN, which validateEngine refuses, never the default in its place.
func schedulerNamespaceShareFromEnv(src source) float64 {
	raw := src.getenv(EnvSchedulerNamespaceShare)
	if raw == "" {
		return defaultSchedulerNamespaceShare
	}
	share, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return math.NaN()
	}
	return share
}

// ValidateEngine is the engine's own check, run at boot.
func (c Config) ValidateEngine() error {
	src := c.env
	problems := []error{c.EngineSettingsErr, c.WebhookSettingsErr, c.SecretKeyErr, c.SigningSecretErr}
	if leaseFloor := c.Webhooks.Timeout + webhookLeaseMargin; time.Duration(c.LeaseMs)*time.Millisecond < leaseFloor {
		problems = append(problems, fmt.Errorf("%s=%d: want at least %s plus %s (%d ms), so a webhook attempt settles before its lease lapses",
			src.name(EnvLeaseMs), c.LeaseMs, src.name(EnvWebhookTimeoutMs), webhookLeaseMargin, leaseFloor.Milliseconds()))
	}
	shareInRange := c.SchedulerNamespaceShare > 0 && c.SchedulerNamespaceShare <= 1
	if !shareInRange {
		problems = append(problems, fmt.Errorf("%s=%v: want a share above 0 and at most 1", src.name(EnvSchedulerNamespaceShare), c.SchedulerNamespaceShare))
	}
	return errors.Join(problems...)
}
