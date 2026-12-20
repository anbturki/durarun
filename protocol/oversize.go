package protocol

import (
	"bytes"
	"encoding/json"
)

// opcodesKey and nameKey are the result-body and opcode fields CutStep looks for.
const (
	opcodesKey = "opcodes"
	nameKey    = "name"
)

// CutStep reads the first bytes of a result body that MaxMessageBytes cut short and names
// the step whose opcode the cut fell in: the one whose output made the reply too large.
// It answers "" when the cut fell outside an opcode (a final result's data) or before the
// opcode's name was sent.
func CutStep(prefix []byte) string {
	dec := json.NewDecoder(bytes.NewReader(prefix))
	if !OpensJSON(dec, '{') {
		return ""
	}
	for dec.More() {
		key, ok := NextJSONString(dec)
		if !ok {
			return ""
		}
		if key == opcodesKey {
			return cutOpcode(dec)
		}
		if SkipJSONValue(dec) != nil {
			return ""
		}
	}
	return ""
}

func cutOpcode(dec *json.Decoder) string {
	if !OpensJSON(dec, '[') {
		return ""
	}
	for dec.More() {
		name, whole := opcodeName(dec)
		if !whole {
			return name
		}
	}
	return ""
}

// opcodeName reads one opcode object; whole is false when the prefix ends inside it.
func opcodeName(dec *json.Decoder) (name string, whole bool) {
	if !OpensJSON(dec, '{') {
		return "", false
	}
	for dec.More() {
		key, ok := NextJSONString(dec)
		if !ok {
			return name, false
		}
		if key == nameKey {
			if name, ok = NextJSONString(dec); !ok {
				return "", false
			}
			continue
		}
		if SkipJSONValue(dec) != nil {
			return name, false
		}
	}
	_, err := dec.Token()
	return name, err == nil
}

// SkipJSONValue reads past the next value, nested ones included.
func SkipJSONValue(dec *json.Decoder) error {
	depth := 0
	for {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{', '[':
				depth++
			default:
				depth--
			}
		}
		if depth == 0 {
			return nil
		}
	}
}

// OpensJSON reads the next token and reports whether it is the delimiter want.
func OpensJSON(dec *json.Decoder, want json.Delim) bool {
	tok, err := dec.Token()
	delim, ok := tok.(json.Delim)
	return err == nil && ok && delim == want
}

// NextJSONString reads the next token as a string.
func NextJSONString(dec *json.Decoder) (string, bool) {
	tok, err := dec.Token()
	s, ok := tok.(string)
	return s, err == nil && ok
}
