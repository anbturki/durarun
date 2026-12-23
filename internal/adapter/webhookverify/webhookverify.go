// Package webhookverify verifies an inbound webhook request against a source's
// signing scheme. Each scheme is a SchemeVerifier adapter behind a registry, so a
// new scheme is a new adapter file plus one registry entry, never a new switch case.
package webhookverify

import (
	"fmt"
	"net/http"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/clock"
)

// SchemeVerifier checks one signing scheme's request headers against the raw body
// using the source's secret. One adapter implements it per scheme.
type SchemeVerifier interface {
	Verify(secret []byte, h http.Header, body []byte) error
}

// Verifier resolves the SchemeVerifier for a source's scheme from a registry built
// once at construction.
type Verifier struct {
	adapters map[domain.SigningScheme]SchemeVerifier
}

// New builds a Verifier. An optional clock backs schemes with a timestamp-tolerance
// window (Stripe); with none, the system clock is used, so existing call sites that
// pass no argument keep the production behavior.
func New(clk ...domain.Clock) Verifier {
	var now domain.Clock = clock.New()
	if len(clk) > 0 && clk[0] != nil {
		now = clk[0]
	}
	return Verifier{adapters: map[domain.SigningScheme]SchemeVerifier{
		domain.SchemeHMACSHA256:       hmacVerifier{},
		domain.SchemeStripe:           newStripeVerifier(now),
		domain.SchemeGitHub:           githubVerifier{},
		domain.SchemeStandardWebhooks: newStandardWebhooksVerifier(now),
	}}
}

// Verify returns nil on a good signature, or a domain.WebhookVerifyError carrying a
// non-sensitive Reason (and the wrapped scheme error for server-side logging) on
// failure, so the caller can report why a delivery was rejected.
func (v Verifier) Verify(scheme domain.SigningScheme, secret []byte, h http.Header, body []byte) error {
	adapter, ok := v.adapters[scheme]
	if !ok {
		return domain.WebhookVerifyError{
			Reason: domain.ReasonUnsupportedScheme,
			Err:    fmt.Errorf("webhookverify: unsupported scheme %q", scheme),
		}
	}
	if err := adapter.Verify(secret, h, body); err != nil {
		return domain.WebhookVerifyError{Reason: classify(err), Err: err}
	}
	return nil
}
