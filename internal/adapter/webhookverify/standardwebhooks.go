package webhookverify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// Standard Webhooks headers. The signed content is "{id}.{timestamp}.{body}" and the
// signature is base64(HMAC-SHA256), so all three headers are required to verify.
// https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
const (
	StandardWebhooksIDHeader        = "webhook-id"
	StandardWebhooksTimestampHeader = "webhook-timestamp"
	StandardWebhooksSignatureHeader = "webhook-signature"
)

// standardWebhooksVersion is the symmetric-signature tag; other tags (e.g. the v1a
// asymmetric scheme) are skipped so an unrelated version can't be treated as a match.
const standardWebhooksVersion = "v1"

// standardWebhooksSecretPrefix is the conventional secret label; it is stripped before
// the remainder is base64-decoded into the HMAC key.
const standardWebhooksSecretPrefix = "whsec_"

// standardWebhooksTolerance bounds timestamp age against replay; 5 minutes matches the
// reference libraries' default window.
const standardWebhooksTolerance = 5 * time.Minute

var (
	errStandardWebhooksNoHeader  = errors.New("missing Standard Webhooks headers")
	errStandardWebhooksMalformed = errors.New("malformed Standard Webhooks headers")
	errStandardWebhooksStale     = errors.New("timestamp outside the standard-webhooks tolerance")
	errStandardWebhooksNoMatch   = errors.New("no standard-webhooks v1 signature matched")
	errStandardWebhooksSecret    = errors.New("secret is not valid base64")
)

// standardWebhooksVerifier implements the Standard Webhooks symmetric check: HMAC-SHA256
// over "{id}.{timestamp}.{body}", base64-encoded, compared in constant time against any
// v1 entry in the space-delimited signature header (a rolled secret yields several).
type standardWebhooksVerifier struct {
	now       domain.Clock
	tolerance time.Duration
}

func newStandardWebhooksVerifier(now domain.Clock) standardWebhooksVerifier {
	return standardWebhooksVerifier{now: now, tolerance: standardWebhooksTolerance}
}

func (s standardWebhooksVerifier) Verify(secret []byte, h http.Header, body []byte) error {
	id := h.Get(StandardWebhooksIDHeader)
	tsRaw := h.Get(StandardWebhooksTimestampHeader)
	sigRaw := h.Get(StandardWebhooksSignatureHeader)
	if id == "" || tsRaw == "" || sigRaw == "" {
		return errStandardWebhooksNoHeader
	}
	t, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return errStandardWebhooksMalformed
	}
	tolerance := int64(s.tolerance / time.Second)
	if age := s.now.Now().Unix() - t; age > tolerance || age < -tolerance {
		return errStandardWebhooksStale
	}
	key, err := standardWebhooksKey(secret)
	if err != nil {
		return err
	}
	expected := standardWebhooksCompute(key, id, tsRaw, body)
	sigs := parseStandardWebhooksSignatures(sigRaw)
	if len(sigs) == 0 {
		return errStandardWebhooksMalformed
	}
	for _, sig := range sigs {
		if hmac.Equal([]byte(expected), []byte(sig)) {
			return nil
		}
	}
	return errStandardWebhooksNoMatch
}

// standardWebhooksKey derives the HMAC key: the secret is conventionally the base64 key
// prefixed with whsec_, so the label is stripped and the remainder base64-decoded.
func standardWebhooksKey(secret []byte) ([]byte, error) {
	raw := strings.TrimPrefix(string(secret), standardWebhooksSecretPrefix)
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, errStandardWebhooksSecret
	}
	return key, nil
}

func standardWebhooksCompute(key []byte, id, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(id))
	mac.Write([]byte("."))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// parseStandardWebhooksSignatures returns the base64 payload of every v1 entry in the
// space-delimited header; entries without the v1 tag are ignored to prevent a downgrade.
func parseStandardWebhooksSignatures(v string) []string {
	var sigs []string
	for _, entry := range strings.Split(v, " ") {
		version, sig, ok := strings.Cut(entry, ",")
		if !ok || version != standardWebhooksVersion {
			continue
		}
		sigs = append(sigs, sig)
	}
	return sigs
}
