package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// The outbound webhook delivery settings. Defaults follow Standard
// Webhooks (https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md:
// "Request timeouts" 15 to 30 s, "Retry schedule") and Svix's retry and disable rules
// (https://docs.svix.com/retries).
const (
	EnvWebhookSweepMs                  = Prefix + "WEBHOOK_SWEEP_MS"
	EnvWebhookTimeoutMs                = Prefix + "WEBHOOK_TIMEOUT_MS"
	EnvWebhookAllowCIDRs               = Prefix + "WEBHOOK_ALLOW_CIDRS"
	EnvWebhookRetryScheduleSeconds     = Prefix + "WEBHOOK_RETRY_SCHEDULE_SECONDS"
	EnvWebhookRetryJitterPercent       = Prefix + "WEBHOOK_RETRY_JITTER_PERCENT"
	EnvWebhookRetryAfterMaxSeconds     = Prefix + "WEBHOOK_RETRY_AFTER_MAX_SECONDS"
	EnvWebhookWorkers                  = Prefix + "WEBHOOK_WORKERS"
	EnvWebhookEndpointConcurrency      = Prefix + "WEBHOOK_ENDPOINT_CONCURRENCY"
	EnvWebhookRotationOverlapHours     = Prefix + "WEBHOOK_ROTATION_OVERLAP_HOURS"
	EnvWebhookAutoDisable              = Prefix + "WEBHOOK_AUTO_DISABLE"
	EnvWebhookDisableAfterFailingHours = Prefix + "WEBHOOK_DISABLE_AFTER_FAILING_HOURS"
	EnvWebhookAllowHTTP                = Prefix + "WEBHOOK_ALLOW_HTTP"
	EnvWebhookMaxPayloadBytes          = Prefix + "WEBHOOK_MAX_PAYLOAD_BYTES"
	EnvWebhookThrottleMinDelayMs       = Prefix + "WEBHOOK_THROTTLE_MIN_DELAY_MS"
	EnvWebhookThrottleMaxDelaySeconds  = Prefix + "WEBHOOK_THROTTLE_MAX_DELAY_SECONDS"
	// envWebhookMaxAttemptsRemoved is refused at boot: the schedule's length is the budget.
	envWebhookMaxAttemptsRemoved = Prefix + "WEBHOOK_MAX_ATTEMPTS"
)

// defaultWebhookRetrySchedule waits immediately, 5 s, 5 min, 30 min, 2 h, 5 h, 10 h, 10 h:
// Svix's schedule, eight attempts over about 27.5 hours.
var defaultWebhookRetrySchedule = []time.Duration{
	0, 5 * time.Second, 5 * time.Minute, 30 * time.Minute, 2 * time.Hour, 5 * time.Hour, 10 * time.Hour, 10 * time.Hour,
}

// webhookLeaseMargin is how much longer than the POST timeout a delivery's lease must be:
// the endpoint read, the attempt record and the settle around the POST.
const webhookLeaseMargin = 10 * time.Second

const (
	maxWebhookRetrySlots       = 20
	maxWebhookRetrySlotSeconds = 86_400
	maxWebhookWorkers          = 1024
)

var (
	webhookTimeout          = durationSetting{name: EnvWebhookTimeoutMs, unit: time.Millisecond, least: 5_000, most: 30_000, fallback: 15 * time.Second}
	webhookRetryAfterMax    = durationSetting{name: EnvWebhookRetryAfterMaxSeconds, unit: time.Second, least: 0, most: maxWebhookRetrySlotSeconds, fallback: time.Hour}
	webhookRotationOverlap  = durationSetting{name: EnvWebhookRotationOverlapHours, unit: time.Hour, least: 0, most: int64(domain.WebhookMaxRotationOverlap / time.Hour), fallback: 24 * time.Hour}
	webhookDisableAfter     = durationSetting{name: EnvWebhookDisableAfterFailingHours, unit: time.Hour, least: 24, most: 720, fallback: 120 * time.Hour}
	webhookJitterPercent    = intSetting{name: EnvWebhookRetryJitterPercent, least: 0, most: 50, fallback: 20}
	webhookWorkers          = intSetting{name: EnvWebhookWorkers, least: 0, most: maxWebhookWorkers, fallback: 32}
	webhookEndpointInFlight = intSetting{name: EnvWebhookEndpointConcurrency, least: 1, most: 32, fallback: 4}
	webhookMaxPayloadBytes  = intSetting{name: EnvWebhookMaxPayloadBytes, least: 1024, most: 262_144, fallback: 65_536}
	// A throttled endpoint's first delay, and the most it doubles to: Standard
	// Webhooks says to throttle on 429, 502 and 504 and names no rate.
	webhookThrottleMinDelay = durationSetting{name: EnvWebhookThrottleMinDelayMs, unit: time.Millisecond, least: 100, most: 60_000, fallback: time.Second}
	webhookThrottleMaxDelay = durationSetting{name: EnvWebhookThrottleMaxDelaySeconds, unit: time.Second, least: 1, most: 3_600, fallback: time.Minute}
)

// WebhookSettings bound outbound delivery. RetrySchedule[0] is the wait before the first
// attempt and RetrySchedule[n] the wait after the n-th failure; its length is the attempt
// budget. RetryJitter spreads each wait by that share of itself either way.
type WebhookSettings struct {
	SweepInterval       time.Duration
	Timeout             time.Duration
	AllowCIDRs          string
	RetrySchedule       []time.Duration
	RetryJitter         float64
	RetryAfterMax       time.Duration
	Workers             int
	EndpointConcurrency int
	RotationOverlap     time.Duration
	AutoDisable         bool
	DisableAfterFailing time.Duration
	AllowHTTP           bool
	MaxPayloadBytes     int
	ThrottleMinDelay    time.Duration
	ThrottleMaxDelay    time.Duration
}

// webhookSettingsFromEnv reads the delivery settings; the error names every variable out
// of bounds, and the defaults stand in their place.
func webhookSettingsFromEnv(src source) (WebhookSettings, error) {
	var problems []error
	read := func(s durationSetting) time.Duration {
		v, err := s.read(src)
		problems = append(problems, err)
		return v
	}
	readInt := func(s intSetting) int {
		v, err := s.read(src)
		problems = append(problems, err)
		return v
	}
	schedule, err := webhookRetryScheduleFromEnv(src)
	problems = append(problems, err, boolSettingErr(src, EnvWebhookAutoDisable), boolSettingErr(src, EnvWebhookAllowHTTP))
	if _, set := src.lookupEnv(envWebhookMaxAttemptsRemoved); set {
		problems = append(problems, fmt.Errorf("%s is no longer read: set %s, whose length is the attempt budget", src.name(envWebhookMaxAttemptsRemoved), src.name(EnvWebhookRetryScheduleSeconds)))
	}
	settings := WebhookSettings{
		SweepInterval:       time.Duration(src.getenvInt(EnvWebhookSweepMs, 1_000)) * time.Millisecond,
		Timeout:             read(webhookTimeout),
		AllowCIDRs:          src.getenv(EnvWebhookAllowCIDRs),
		RetrySchedule:       schedule,
		RetryJitter:         float64(readInt(webhookJitterPercent)) / 100,
		RetryAfterMax:       read(webhookRetryAfterMax),
		Workers:             readInt(webhookWorkers),
		EndpointConcurrency: readInt(webhookEndpointInFlight),
		RotationOverlap:     read(webhookRotationOverlap),
		AutoDisable:         src.getenv(EnvWebhookAutoDisable) != "false",
		DisableAfterFailing: read(webhookDisableAfter),
		AllowHTTP:           src.getenv(EnvWebhookAllowHTTP) == "true",
		MaxPayloadBytes:     readInt(webhookMaxPayloadBytes),
		ThrottleMinDelay:    read(webhookThrottleMinDelay),
		ThrottleMaxDelay:    read(webhookThrottleMaxDelay),
	}
	if settings.ThrottleMaxDelay < settings.ThrottleMinDelay {
		problems = append(problems, fmt.Errorf("%s must be at least %s", src.name(EnvWebhookThrottleMaxDelaySeconds), src.name(EnvWebhookThrottleMinDelayMs)))
	}
	return settings, errors.Join(problems...)
}

func webhookRetryScheduleFromEnv(src source) ([]time.Duration, error) {
	raw, set := src.lookupEnv(EnvWebhookRetryScheduleSeconds)
	if !set || raw == "" {
		return defaultWebhookRetrySchedule, nil
	}
	refused := fmt.Errorf("%s=%q: want 1 to %d comma-separated whole seconds from 0 to %d", src.name(EnvWebhookRetryScheduleSeconds), raw, maxWebhookRetrySlots, maxWebhookRetrySlotSeconds)
	parts := strings.Split(raw, ",")
	if len(parts) > maxWebhookRetrySlots {
		return defaultWebhookRetrySchedule, refused
	}
	schedule := make([]time.Duration, 0, len(parts))
	for _, part := range parts {
		seconds, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil || seconds < 0 || seconds > maxWebhookRetrySlotSeconds {
			return defaultWebhookRetrySchedule, refused
		}
		schedule = append(schedule, time.Duration(seconds)*time.Second)
	}
	return schedule, nil
}

func boolSettingErr(src source, name string) error {
	switch src.getenv(name) {
	case "", "true", "false":
		return nil
	default:
		return fmt.Errorf("%s=%q: want true or false", src.name(name), src.getenv(name))
	}
}
