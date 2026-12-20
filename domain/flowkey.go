package domain

import (
	"encoding/json"
	"strconv"
	"strings"
)

// Limiter control names namespace a workflow's GCRA buckets by concern so its
// throttle and rateLimit (and other workflows) never share state.
const (
	ThrottleControl  = "throttle"
	RateLimitControl = "ratelimit"
)

// LimitKey builds a Limiter scope key from a control name, workflow, and derived key.
func LimitKey(control, workflow, derived string) string {
	return control + ":" + workflow + ":" + derived
}

// ValidKeyPath reports whether a dotted flow-key path is structurally well-formed.
// An empty path is valid (it selects the workflow-global scope by design); a non-empty
// path with any empty segment (a leading dot, trailing dot, or "..") is not, since it
// derives to "" and silently collapses every event into that one shared scope. It cannot
// catch a well-formed-but-wrong path, only a malformed one.
func ValidKeyPath(path string) bool {
	if path == "" {
		return true
	}
	for _, seg := range strings.Split(path, ".") {
		if seg == "" {
			return false
		}
	}
	return true
}

// DeriveKey extracts a scoping key from event data by dotted field path (e.g.
// "accountId" or "user.id"). An empty path, missing field, or non-scalar value
// yields "" (the workflow-global scope).
func DeriveKey(input json.RawMessage, path string) string {
	if path == "" || len(input) == 0 {
		return ""
	}
	var cur any
	if err := json.Unmarshal(input, &cur); err != nil {
		return ""
	}
	for _, seg := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur = m[seg]
	}
	switch v := cur.(type) {
	case string:
		return v
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return ""
	}
}
