package embed

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/internal/app/webhookdelivery"
	"github.com/anbturki/durarun/internal/config"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/internal/secretbox"
)

// openSecretCipher builds the AES-GCM cipher that seals stored secrets at rest from the
// hex-encoded engine key. An empty key disables the features that need sealing (nil cipher); a present but
// malformed/wrong-length key is fatal so a misconfiguration fails closed at startup.
func openSecretCipher(cfg config.Config) (*secretbox.Cipher, error) {
	if cfg.SecretKey == "" {
		return nil, nil
	}
	key, err := hex.DecodeString(cfg.SecretKey)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cfg.EnvName(config.EnvSecretKey), err)
	}
	cipher, err := secretbox.New(key)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", cfg.EnvName(config.EnvSecretKey), err)
	}
	return cipher, nil
}

// newGuardedClient dials only what the egress policy allows (DialContext, so TLS keeps the
// URL's SNI) and never follows a redirect, which could bounce a signed POST elsewhere.
func newGuardedClient(policy egress.Policy, timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		Transport:     &http.Transport{DialContext: policy.DialContext},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// standardWebhooksSigners hands the sweeper the Standard Webhooks signing adapter without
// the app package importing it.
type standardWebhooksSigners struct{}

func (standardWebhooksSigners) NewSigner(secrets ...string) (webhookdelivery.Signer, error) {
	return signing.NewStandardWebhooks(secrets...)
}

func webhookRetryPolicy(w config.WebhookSettings) webhookdelivery.RetryPolicy {
	return webhookdelivery.RetryPolicy{Schedule: w.RetrySchedule, Jitter: w.RetryJitter, RetryAfterMax: w.RetryAfterMax, Random: rand.Float64}
}

func webhookURLPolicy(w config.WebhookSettings) webhookcfg.URLPolicy {
	return webhookcfg.URLPolicy{AllowHTTP: w.AllowHTTP}
}

func webhookThrottlePolicy(w config.WebhookSettings) domain.WebhookThrottlePolicy {
	return domain.WebhookThrottlePolicy{MinDelay: w.ThrottleMinDelay, MaxDelay: w.ThrottleMaxDelay, RetryAfterMax: w.RetryAfterMax}
}
