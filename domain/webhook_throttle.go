package domain

import (
	"net/http"
	"time"
)

// WebhookThrottle slows the deliveries to one endpoint after it answered 429, 502 or 504
// (Standard Webhooks, "Delivery success and failure": "it's recommended to throttle"). While
// Delay is set the endpoint has one delivery in flight and none is sent before Until.
// ChangedAt is when Delay last changed: only an answer to a request sent after then moves it,
// so a wave of requests in flight together counts once.
type WebhookThrottle struct {
	Delay     time.Duration
	Until     *time.Time
	ChangedAt *time.Time
}

func (t WebhookThrottle) Active() bool { return t.Delay > 0 }

// WebhookThrottleAnswer is how one request to the endpoint was answered.
type WebhookThrottleAnswer struct {
	SentAt     time.Time
	At         time.Time
	Throttled  bool
	Succeeded  bool
	RetryAfter time.Duration
}

// WebhookThrottlePolicy bounds the delay between sends to a throttled endpoint, and how long
// a Retry-After may pause it.
type WebhookThrottlePolicy struct {
	MinDelay      time.Duration
	MaxDelay      time.Duration
	RetryAfterMax time.Duration
}

// throttleGrowth doubles the delay on each throttle answer and halves it on each success.
const throttleGrowth = 2

// WebhookThrottleStatus reports a status Standard Webhooks says to throttle on.
func WebhookThrottleStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusBadGateway || code == http.StatusGatewayTimeout
}

// Next is the throttle after answer.
func (p WebhookThrottlePolicy) Next(cur WebhookThrottle, answer WebhookThrottleAnswer) WebhookThrottle {
	switch {
	case answer.Throttled:
		return p.slowed(cur, answer)
	case !cur.Active():
		return WebhookThrottle{}
	case answer.Succeeded && cur.sentSinceChange(answer):
		return p.recovered(cur, answer.At)
	case answer.Succeeded:
		return cur
	default:
		return paced(cur, cur.Delay, answer.At, cur.ChangedAt)
	}
}

func (p WebhookThrottlePolicy) slowed(cur WebhookThrottle, answer WebhookThrottleAnswer) WebhookThrottle {
	next := paced(cur, max(cur.Delay, p.MinDelay), answer.At, cur.ChangedAt)
	if cur.sentSinceChange(answer) {
		changed := answer.At
		next = paced(cur, min(max(cur.Delay*throttleGrowth, p.MinDelay), p.MaxDelay), answer.At, &changed)
	}
	pause := answer.At.Add(min(answer.RetryAfter, p.RetryAfterMax))
	if pause.After(*next.Until) {
		next.Until = &pause
	}
	return next
}

func (t WebhookThrottle) sentSinceChange(answer WebhookThrottleAnswer) bool {
	return t.ChangedAt == nil || answer.SentAt.After(*t.ChangedAt)
}

func (p WebhookThrottlePolicy) recovered(cur WebhookThrottle, at time.Time) WebhookThrottle {
	delay := cur.Delay / throttleGrowth
	if delay < p.MinDelay {
		return WebhookThrottle{}
	}
	until := at.Add(delay)
	return WebhookThrottle{Delay: delay, Until: &until, ChangedAt: &at}
}

// paced keeps the next send at least delay after at, never earlier than a pause already set.
func paced(cur WebhookThrottle, delay time.Duration, at time.Time, changedAt *time.Time) WebhookThrottle {
	until := at.Add(delay)
	if cur.Until != nil && cur.Until.After(until) {
		until = *cur.Until
	}
	return WebhookThrottle{Delay: delay, Until: &until, ChangedAt: changedAt}
}
