package redact

import (
	"encoding/json"
	"strings"
)

// defaultSensitiveKeys are field names whose values are masked in captured logs,
// so a developer who logs a credential under an obvious key doesn't persist it.
var defaultSensitiveKeys = []string{
	"password", "passwd", "secret", "token", "apikey", "api_key",
	"authorization", "auth", "credential", "credentials", "cookie", "session",
}

const maskValue = "[redacted]"

// Fields masks the values of sensitive keys in structured log fields, matched by a
// case-insensitive key-name denylist. It is the application-level chokepoint for
// log payloads - distinct from the DSN scrubbing elsewhere in this package.
type Fields struct {
	deny map[string]struct{}
}

// NewFields builds a redactor from the default denylist plus extra comma-separated
// key names (the DURARUN_REDACT_KEYS value). Matching is case-insensitive.
func NewFields(extra string) *Fields {
	deny := make(map[string]struct{}, len(defaultSensitiveKeys))
	for _, k := range defaultSensitiveKeys {
		deny[k] = struct{}{}
	}
	for _, k := range strings.Split(extra, ",") {
		if k = strings.ToLower(strings.TrimSpace(k)); k != "" {
			deny[k] = struct{}{}
		}
	}
	return &Fields{deny: deny}
}

// Apply returns a redacted copy of a JSON object of log fields, masking the value
// of any denied key (recursing into nested objects and arrays so a secret nested
// under a benign key is still caught). A non-object or unparseable payload is
// returned unchanged - there are no keys to match.
func (f *Fields) Apply(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return raw
	}
	f.redactMap(m)
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

func (f *Fields) redactMap(m map[string]any) {
	for k, v := range m {
		if _, denied := f.deny[strings.ToLower(k)]; denied {
			m[k] = maskValue
			continue
		}
		f.redactValue(v)
	}
}

func (f *Fields) redactValue(v any) {
	switch child := v.(type) {
	case map[string]any:
		f.redactMap(child)
	case []any:
		for _, e := range child {
			f.redactValue(e)
		}
	}
}
