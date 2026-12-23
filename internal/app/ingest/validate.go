package ingest

import (
	"encoding/json"
	"strings"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// forbiddenRune is NUL: Postgres has no representation for it in text or jsonb, so an
// event carrying it must never reach a store write. A literal unescaped NUL in the
// request body is already invalid JSON and rejected by the decoder before this runs;
// the only way it reaches a field is a JSON NUL escape (backslash, u, four zero
// digits), which decodes to this rune.
const forbiddenRune = '\x00'

// Field names are the wire names in protocol.EventRequest, so a rejection message
// points at the JSON key the caller actually sent.
const (
	eventFieldName      = "name"
	eventFieldApp       = "app"
	eventFieldRunner    = "runner"
	eventFieldDedupeID  = "dedupeId"
	eventFieldTargetApp = "targetApp"
	eventFieldSession   = "session"
	eventFieldData      = "data"
)

// validateEventRequest rejects an event Postgres cannot store, before any store write
// is attempted: every text field the ingest path binds as a query parameter, plus the
// jsonb payload. It also holds the wire contract's bounds, because a transport that maps
// its fields out of data it does not control - a dotted path into a payload - has no
// earlier place to be told the value is unusable.
func validateEventRequest(req protocol.EventRequest) error {
	fields := []struct {
		name  string
		value string
	}{
		{eventFieldName, req.Name},
		{eventFieldApp, req.App},
		{eventFieldRunner, req.Runner},
		{eventFieldDedupeID, req.DedupeID},
		{eventFieldTargetApp, req.TargetApp},
		{eventFieldSession, req.Session},
	}
	for _, field := range fields {
		if strings.ContainsRune(field.value, forbiddenRune) {
			return domain.InvalidEventFieldError{Field: field.name}
		}
	}
	if err := validateEventBounds(req); err != nil {
		return err
	}
	return validateEventData(req.Data)
}

// validateEventBounds mirrors the gate the internal listener already applies, so a caller
// reaching Ingest by any route is held to one contract.
//
// The field order matches that gate's deliberately: both run first-fault-wins, so a request
// breaking two bounds would otherwise be refused for one reason over REST and a different
// one here, and only one of the two answers would be actionable.
func validateEventBounds(req protocol.EventRequest) error {
	if strings.TrimSpace(req.Name) == "" {
		return domain.MissingEventFieldError{Field: eventFieldName}
	}
	bounded := []struct {
		name  string
		value string
		limit int
	}{
		{eventFieldName, req.Name, protocol.MaxNameLen},
		{eventFieldApp, req.App, protocol.MaxNameLen},
		{eventFieldRunner, req.Runner, protocol.MaxNameLen},
		{eventFieldTargetApp, req.TargetApp, protocol.MaxNameLen},
		{eventFieldDedupeID, req.DedupeID, protocol.MaxDedupeIDLen},
		{eventFieldSession, req.Session, protocol.MaxNameLen},
	}
	for _, field := range bounded {
		if len(field.value) > field.limit {
			return domain.EventFieldTooLongError{Field: field.name, Limit: field.limit}
		}
	}
	return domain.ValidateTags(req.Tags)
}

// validateEventData decodes data rather than scanning the raw wire bytes, so a
// sequence that merely looks like a NUL escape (e.g. an escaped backslash followed by
// literal text) is never mistaken for the NUL rune it would decode to.
func validateEventData(data json.RawMessage) error {
	if len(data) == 0 {
		return nil
	}
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return domain.InvalidEventFieldError{Field: eventFieldData}
	}
	if containsForbiddenRune(v) {
		return domain.InvalidEventFieldError{Field: eventFieldData}
	}
	return nil
}

func containsForbiddenRune(v any) bool {
	switch t := v.(type) {
	case string:
		return strings.ContainsRune(t, forbiddenRune)
	case map[string]any:
		for k, val := range t {
			if strings.ContainsRune(k, forbiddenRune) || containsForbiddenRune(val) {
				return true
			}
		}
	case []any:
		for _, val := range t {
			if containsForbiddenRune(val) {
				return true
			}
		}
	}
	return false
}
