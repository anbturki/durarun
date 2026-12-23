package webhookverify

import (
	"net/http"

	"github.com/anbturki/durarun/internal/adapter/signing"
)

// hmacVerifier is the default scheme: the engine's own X-Duraton-Signature
// HMAC-SHA256, verified with the source's secret (an inbound source has no fallback).
type hmacVerifier struct{}

func (hmacVerifier) Verify(secret []byte, h http.Header, body []byte) error {
	return signing.NewHMAC(string(secret), "").Verify(h, body)
}
