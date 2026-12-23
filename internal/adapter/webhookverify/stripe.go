package webhookverify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// StripeSignatureHeader carries Stripe's `t=<unix>,v1=<hex>[,v1=<hex>...]` signature.
// https://docs.stripe.com/webhooks#verify-manually
const StripeSignatureHeader = "Stripe-Signature"

// stripeDefaultTolerance bounds timestamp age to defeat replay of a captured request;
// 5 minutes matches Stripe's own libraries.
const stripeDefaultTolerance = 5 * time.Minute

var (
	errStripeNoHeader  = errors.New("missing Stripe-Signature header")
	errStripeMalformed = errors.New("malformed Stripe-Signature header")
	errStripeStale     = errors.New("Stripe-Signature timestamp outside tolerance")
	errStripeNoMatch   = errors.New("no Stripe-Signature v1 matched")
)

// stripeVerifier implements Stripe's manual signature check: HMAC-SHA256 over the
// signed payload "<t>.<body>", hex-encoded, compared in constant time against any v1
// (a rolled endpoint secret produces several v1 values at once).
type stripeVerifier struct {
	now       domain.Clock
	tolerance time.Duration
}

func newStripeVerifier(now domain.Clock) stripeVerifier {
	return stripeVerifier{now: now, tolerance: stripeDefaultTolerance}
}

func (s stripeVerifier) Verify(secret []byte, h http.Header, body []byte) error {
	t, v1s, err := parseStripeSignature(h.Get(StripeSignatureHeader))
	if err != nil {
		return err
	}
	tolerance := int64(s.tolerance / time.Second)
	if age := s.now.Now().Unix() - t; age > tolerance || age < -tolerance {
		return errStripeStale
	}
	expected := stripeCompute(secret, t, body)
	for _, sig := range v1s {
		if hmac.Equal([]byte(expected), []byte(sig)) {
			return nil
		}
	}
	return errStripeNoMatch
}

func stripeCompute(secret []byte, t int64, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(strconv.FormatInt(t, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// parseStripeSignature extracts the timestamp and every v1 value; schemes other than
// v1 (e.g. Stripe's v0 test signature) are ignored to prevent a downgrade.
func parseStripeSignature(v string) (t int64, v1s []string, err error) {
	if v == "" {
		return 0, nil, errStripeNoHeader
	}
	for _, part := range strings.Split(v, ",") {
		key, val, ok := strings.Cut(part, "=")
		if !ok {
			return 0, nil, errStripeMalformed
		}
		switch strings.TrimSpace(key) {
		case "t":
			t, err = strconv.ParseInt(strings.TrimSpace(val), 10, 64)
			if err != nil {
				return 0, nil, errStripeMalformed
			}
		case "v1":
			v1s = append(v1s, strings.TrimSpace(val))
		}
	}
	if t == 0 || len(v1s) == 0 {
		return 0, nil, errStripeMalformed
	}
	return t, v1s, nil
}
