package domain

import (
	"math"
	"time"
)

// BackoffStrategy selects how retry delay grows with attempts.
type BackoffStrategy string

const (
	BackoffFixed       BackoffStrategy = "fixed"
	BackoffLinear      BackoffStrategy = "linear"
	BackoffExponential BackoffStrategy = "exponential"
)

const (
	defaultInitialDelayMs int64 = 1_000
	defaultMaxDelayMs     int64 = 30_000
	// A longer wait would overflow time.Duration into a negative one.
	longestDelayMs = math.MaxInt64 / int64(time.Millisecond)
)

// RetryPolicy bounds and shapes step retries. Ported from executorjs
// retry-policy.ts. Kept as data + a pure function (not a Strategy interface);
// three arithmetic branches do not warrant polymorphism.
type RetryPolicy struct {
	MaxAttempts    int
	Backoff        BackoffStrategy
	InitialDelayMs int64
	MaxDelayMs     int64
}

// DefaultRetryPolicy retries once (no retry) with fixed backoff.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 1, Backoff: BackoffFixed}
}

// ParseBackoff maps a wire backoff name to a strategy, defaulting unknown or empty
// values to fixed. Kept lenient so an unrecognized value degrades safely rather than
// failing a registration or a step.
func ParseBackoff(name string) BackoffStrategy {
	switch BackoffStrategy(name) {
	case BackoffLinear:
		return BackoffLinear
	case BackoffExponential:
		return BackoffExponential
	default:
		return BackoffFixed
	}
}

// NewRetryPolicy builds a policy from wire primitives, keeping domain free of the
// protocol package. maxAttempts is clamped to a floor of 1; a nil or non-positive
// delay is left at zero so ComputeBackoffDelay applies its own default.
func NewRetryPolicy(maxAttempts int, backoff string, initialDelayMs, maxDelayMs *int64) RetryPolicy {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	policy := RetryPolicy{MaxAttempts: maxAttempts, Backoff: ParseBackoff(backoff)}
	if initialDelayMs != nil && *initialDelayMs > 0 {
		policy.InitialDelayMs = *initialDelayMs
	}
	if maxDelayMs != nil && *maxDelayMs > 0 {
		policy.MaxDelayMs = *maxDelayMs
	}
	return policy
}

// ComputeBackoffDelay returns the wait before the given 1-indexed attempt.
// Exponential = initial * 2^(attempt-1); all variants capped at MaxDelayMs.
func (p RetryPolicy) ComputeBackoffDelay(attempt int) time.Duration {
	initial := p.InitialDelayMs
	if initial <= 0 {
		initial = defaultInitialDelayMs
	}
	max := p.MaxDelayMs
	if max <= 0 {
		max = defaultMaxDelayMs
	}

	var delay int64
	switch p.Backoff {
	case BackoffExponential:
		// Saturate at max rather than letting initial<<shift overflow int64 into a
		// negative value, which would slip past the cap below and fire instantly.
		shift := attempt - 1
		if shift < 0 {
			shift = 0
		}
		if shift >= 63 || initial > max>>uint(shift) {
			delay = max
		} else {
			delay = initial << uint(shift)
		}
	case BackoffLinear:
		if int64(attempt) > max/initial {
			delay = max
		} else {
			delay = initial * int64(attempt)
		}
	default:
		delay = initial
	}
	if delay > max {
		delay = max
	}
	if delay > longestDelayMs {
		delay = longestDelayMs
	}
	return time.Duration(delay) * time.Millisecond
}
