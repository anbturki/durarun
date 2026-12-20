package httpserver

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
)

// keyset is the opaque cursor of a newest-first list keyed on (created_at, id).
type keyset struct {
	At time.Time `json:"t"`
	ID string    `json:"id"`
}

// ErrCursorInvalid is a cursor this listener did not issue.
var ErrCursorInvalid = errors.New("cursor invalid")

func encodeKeyset(k keyset) string { return EncodeCursor(k) }

// decodeKeyset reads a cursor; "" is the first page.
func decodeKeyset(cursor string) (*keyset, error) {
	if cursor == "" {
		return nil, nil
	}
	var k keyset
	if !DecodeCursor(cursor, &k) || k.ID == "" {
		return nil, ErrCursorInvalid
	}
	return &k, nil
}

// EncodeCursor is the opaque cursor of v, which DecodeCursor reads back.
func EncodeCursor(v any) string {
	raw, _ := json.Marshal(v)
	return encodeRaw(raw)
}

// DecodeCursor reads a cursor EncodeCursor issued into into.
func DecodeCursor(cursor string, into any) bool {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	return err == nil && json.Unmarshal(raw, into) == nil
}

func encodeRaw(raw []byte) string { return base64.RawURLEncoding.EncodeToString(raw) }
