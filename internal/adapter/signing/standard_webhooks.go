package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"

	"github.com/anbturki/durarun/domain"
)

const standardWebhooksVersion = "v1,"

var errNoSecret = errors.New("standard webhooks signer: no secret")

// StandardWebhooks signs a delivery per the Standard Webhooks spec ("Signature scheme",
// https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md):
// base64 HMAC-SHA256 over "msg_id.timestamp.payload", one "v1,<signature>" per secret,
// space delimited, so a receiver holding either secret of a rotation verifies.
type StandardWebhooks struct {
	keys [][]byte
}

// NewStandardWebhooks builds a signer from the current secret first, then any secret a
// rotation replaced.
func NewStandardWebhooks(secrets ...string) (*StandardWebhooks, error) {
	if len(secrets) == 0 {
		return nil, errNoSecret
	}
	keys := make([][]byte, 0, len(secrets))
	for _, secret := range secrets {
		key, err := domain.WebhookSecretKey(secret)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return &StandardWebhooks{keys: keys}, nil
}

// Sign answers the webhook-signature header value.
func (s *StandardWebhooks) Sign(msgID string, timestamp int64, body []byte) string {
	content := []byte(msgID + "." + strconv.FormatInt(timestamp, 10) + ".")
	content = append(content, body...)
	signatures := make([]string, 0, len(s.keys))
	for _, key := range s.keys {
		mac := hmac.New(sha256.New, key)
		mac.Write(content)
		signatures = append(signatures, standardWebhooksVersion+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return strings.Join(signatures, " ")
}
