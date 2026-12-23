package webhookverify

import (
	"errors"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/signing"
)

// classify maps a scheme verifier's error to a stable, non-sensitive reason. Both the
// engine's own HMAC scheme (signing sentinels) and the Stripe scheme (local sentinels)
// fold into one vocabulary, so a caller sees the same reason regardless of scheme.
func classify(err error) domain.WebhookVerifyReason {
	switch {
	case errors.Is(err, signing.ErrNoSignature),
		errors.Is(err, errStripeNoHeader),
		errors.Is(err, errGitHubNoHeader),
		errors.Is(err, errStandardWebhooksNoHeader):
		return domain.ReasonMissingSignature
	case errors.Is(err, signing.ErrMalformedSig),
		errors.Is(err, errStripeMalformed),
		errors.Is(err, errGitHubMalformed),
		errors.Is(err, errStandardWebhooksMalformed):
		return domain.ReasonMalformedSignature
	case errors.Is(err, signing.ErrStaleSig),
		errors.Is(err, errStripeStale),
		errors.Is(err, errStandardWebhooksStale):
		return domain.ReasonTimestampOutOfWindow
	case errors.Is(err, signing.ErrBadSignature),
		errors.Is(err, errStripeNoMatch),
		errors.Is(err, errGitHubNoMatch),
		errors.Is(err, errStandardWebhooksNoMatch):
		return domain.ReasonSignatureMismatch
	default:
		return domain.ReasonVerificationFailed
	}
}
