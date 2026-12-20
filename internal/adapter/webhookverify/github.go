package webhookverify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
)

// GitHubSignatureHeader carries GitHub's `sha256=<hex>` signature: the lowercase hex
// HMAC-SHA256 of the raw request body keyed by the source secret.
// https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
const GitHubSignatureHeader = "X-Hub-Signature-256"

// githubSignaturePrefix guards against a downgrade: GitHub also sends a legacy SHA-1
// `X-Hub-Signature`, which we do not accept, so the value must carry the sha256 tag.
const githubSignaturePrefix = "sha256="

var (
	errGitHubNoHeader  = errors.New("missing X-Hub-Signature-256 header")
	errGitHubMalformed = errors.New("malformed X-Hub-Signature-256 header")
	errGitHubNoMatch   = errors.New("signature header X-Hub-Signature-256 did not match")
)

// githubVerifier implements GitHub's webhook signature check: HMAC-SHA256 over the raw
// body, hex-encoded, compared in constant time against the header's sha256 value.
type githubVerifier struct{}

func (githubVerifier) Verify(secret []byte, h http.Header, body []byte) error {
	got, err := parseGitHubSignature(h.Get(GitHubSignatureHeader))
	if err != nil {
		return err
	}
	expected := githubCompute(secret, body)
	if !hmac.Equal([]byte(expected), []byte(got)) {
		return errGitHubNoMatch
	}
	return nil
}

func githubCompute(secret []byte, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func parseGitHubSignature(v string) (string, error) {
	if v == "" {
		return "", errGitHubNoHeader
	}
	hexSig, ok := strings.CutPrefix(v, githubSignaturePrefix)
	if !ok || hexSig == "" {
		return "", errGitHubMalformed
	}
	return hexSig, nil
}
