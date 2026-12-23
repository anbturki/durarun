package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
)

// invokePreimageVersion is the domain-separation tag prefixed to every invoke preimage.
// It keeps an invoke signature from ever verifying as a webhook signature (which signs
// <t>.<body> with no tag), even if the same key bytes were reused.
const invokePreimageVersion = "v1"

// InvokeSigner signs an outbound runner invoke with the keys supplied at call
// time. It holds no key of its own - the keys arrive with each Sign call. During a
// rotation window it emits one signature per live key so a runner on either verifies.
type InvokeSigner struct {
	now func() time.Time
}

var _ domain.Signer = (*InvokeSigner)(nil)

func NewInvokeSigner() *InvokeSigner {
	return &InvokeSigner{now: time.Now}
}

// Sign returns the signature header name and value for body under keys, or empty strings
// when no key is set (dev mode / unsigned).
func (s *InvokeSigner) Sign(keys domain.InvokeKeys, body []byte) (name, value string) {
	return s.SignAt(s.now().Unix(), keys, body)
}

// SignAt signs with an explicit timestamp so tests can pin the signed instant.
func (s *InvokeSigner) SignAt(t int64, keys domain.InvokeKeys, body []byte) (name, value string) {
	signatures := make([]string, 0, 2)
	if len(keys.Current) > 0 {
		signatures = append(signatures, computeInvoke(keys.Current, t, body, keys.Versioned))
	}
	if len(keys.Previous) > 0 {
		signatures = append(signatures, computeInvoke(keys.Previous, t, body, keys.Versioned))
	}
	if len(signatures) == 0 {
		return "", ""
	}

	var b strings.Builder
	fmt.Fprintf(&b, "t=%d", t)
	for _, sig := range signatures {
		fmt.Fprintf(&b, "&s=%s", sig)
	}
	return SignatureHeader, b.String()
}

// computeInvoke is HMAC-SHA256 over the invoke preimage, hex-encoded. When versioned it
// signs "v1.<unixSecs>.<body>"; otherwise the legacy "<unixSecs>.<body>". The SDK verifier
// accepts both.
func computeInvoke(secret []byte, t int64, body []byte, versioned bool) string {
	mac := hmac.New(sha256.New, secret)
	if versioned {
		mac.Write([]byte(invokePreimageVersion))
		mac.Write([]byte("."))
	}
	mac.Write([]byte(strconv.FormatInt(t, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
