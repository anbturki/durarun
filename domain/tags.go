package domain

import (
	"errors"
	"fmt"
	"regexp"
)

const (
	// MaxTagsPerRun bounds how many tags one run may carry; MaxTagKeyLen and
	// MaxTagValueLen bound a single key and value. Tags are tenant-writable on a
	// customer-facing path, so these caps keep one run from persisting an unbounded
	// index. Over-limit input is rejected (ErrInvalidTag), never truncated.
	MaxTagsPerRun  = 20
	MaxTagKeyLen   = 64
	MaxTagValueLen = 256
)

// tagKeyPattern constrains a tag key to a safe, greppable identifier charset.
var tagKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// ErrInvalidTag is returned when a run's tags violate the documented bounds. It is
// the single match target for transport mapping (to HTTP 400); InvalidTagError
// carries a caller-facing message that names what was wrong without leaking storage
// or wire detail.
var ErrInvalidTag = errors.New("invalid tag")

// InvalidTagError reports a specific tag-validation failure with a message safe to
// return to the caller. It unwraps to ErrInvalidTag.
type InvalidTagError struct{ Reason string }

func (e InvalidTagError) Error() string { return "invalid tag: " + e.Reason }

func (e InvalidTagError) Unwrap() error { return ErrInvalidTag }

// ValidateTags enforces the tag bounds shared by every path that sets run tags
// (events.send ingest and step.runWorkflow). An empty map is valid (no tags).
func ValidateTags(tags map[string]string) error {
	if len(tags) > MaxTagsPerRun {
		return InvalidTagError{Reason: fmt.Sprintf("a run may carry at most %d tags", MaxTagsPerRun)}
	}
	for key, value := range tags {
		if key == "" {
			return InvalidTagError{Reason: "key must not be empty"}
		}
		if len(key) > MaxTagKeyLen {
			return InvalidTagError{Reason: fmt.Sprintf("key too long (max %d characters)", MaxTagKeyLen)}
		}
		if !tagKeyPattern.MatchString(key) {
			return InvalidTagError{Reason: "key may contain only letters, digits, and _ . -"}
		}
		if len(value) > MaxTagValueLen {
			return InvalidTagError{Reason: fmt.Sprintf("value too long (max %d characters)", MaxTagValueLen)}
		}
	}
	return nil
}

// MergeTags overlays child tags on top of parent tags, with the child's value
// winning on a shared key. It mirrors how a runWorkflow child inherits its parent's
// session and layers its own metadata. Returns nil when the result is empty so a run
// with no tags stores no rows.
func MergeTags(parent, child map[string]string) map[string]string {
	if len(parent) == 0 && len(child) == 0 {
		return nil
	}
	merged := make(map[string]string, len(parent)+len(child))
	for k, v := range parent {
		merged[k] = v
	}
	for k, v := range child {
		merged[k] = v
	}
	return merged
}
