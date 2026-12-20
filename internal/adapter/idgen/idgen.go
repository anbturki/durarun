// Package idgen issues run and step identifiers (domain.IDGen).
package idgen

import (
	"crypto/rand"
	"encoding/hex"
)

// Random generates 128-bit hex ids from crypto/rand.
type Random struct{}

func New() Random { return Random{} }

func (Random) NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
