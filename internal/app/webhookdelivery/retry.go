package webhookdelivery

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// RetryPolicy is the delivery schedule as data (Standard Webhooks, "Retry schedule"):
// Schedule[0] is the wait before the first attempt and Schedule[n] the wait after the n-th
// failed one, so its length is the attempt budget. Each wait is spread by +/- Jitter of
// itself, and a Retry-After answer, at most RetryAfterMax, is waited when it is longer.
// Random answers in [0, 1); nil sends every attempt at its slot exactly.
type RetryPolicy struct {
	Schedule      []time.Duration
	Jitter        float64
	RetryAfterMax time.Duration
	Random        func() float64
}

// MaxAttempts is the attempts a delivery gets.
func (p RetryPolicy) MaxAttempts() int { return max(len(p.Schedule), 1) }

// Delay is the wait after attempt failed; a redelivery past the schedule waits its last slot.
func (p RetryPolicy) Delay(attempt int, retryAfter time.Duration) time.Duration {
	if len(p.Schedule) == 0 {
		return min(retryAfter, p.RetryAfterMax)
	}
	slot := p.Schedule[min(max(attempt, 0), len(p.Schedule)-1)]
	if p.Random != nil {
		spread := float64(slot) * p.Jitter * (2*p.Random() - 1)
		slot += time.Duration(spread)
	}
	return max(slot, min(retryAfter, p.RetryAfterMax))
}

// retryAfter reads the Retry-After (RFC 9110 section 10.2.3: delay-seconds or an HTTP-date)
// of a 503 or of an answer Standard Webhooks says to throttle on (429, 502, 504) as a wait
// from now; anything else, or a value that does not parse, answers none.
func retryAfter(resp *http.Response, now time.Time) time.Duration {
	honoured := resp.StatusCode == http.StatusServiceUnavailable || domain.WebhookThrottleStatus(resp.StatusCode)
	raw := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if !honoured || raw == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return max(time.Duration(min(seconds, maxRetryAfterSeconds))*time.Second, 0)
	}
	at, err := http.ParseTime(raw)
	if err != nil {
		return 0
	}
	return max(at.Sub(now), 0)
}

// maxRetryAfterSeconds keeps a hostile delay-seconds from overflowing a Duration; the
// policy's RetryAfterMax bounds what is waited.
const maxRetryAfterSeconds = 1 << 32
