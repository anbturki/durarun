package protocol

import (
	"crypto/sha256"
	"encoding/hex"
)

// HashStepID maps a human-readable step id to the opaque memo key used in
// InvokeRequest.Steps and Opcode.ID. Must produce byte-identical output to the
// TS sdk/src/protocol/hash.ts (golden-vector tested).
func HashStepID(stepID string) string {
	sum := sha256.Sum256([]byte(stepID))
	return hex.EncodeToString(sum[:])
}
