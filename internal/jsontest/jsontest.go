// Package jsontest compares JSON in tests without depending on any store.
package jsontest

import (
	"encoding/json"
	"reflect"
	"testing"
)

// SameJSON compares two JSON documents by value. jsonb re-serializes with its own spacing
// and key order, so `{"k":"v"}` comes back as `{"k": "v"}`.
func SameJSON(t testing.TB, got []byte, want string) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(got, &a); err != nil {
		return false
	}
	if err := json.Unmarshal([]byte(want), &b); err != nil {
		t.Fatalf("want is not JSON: %s", want)
	}
	return reflect.DeepEqual(a, b)
}
