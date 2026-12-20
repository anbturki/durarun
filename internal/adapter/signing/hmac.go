package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// SignatureHeader carries the request signature as `t=<unixSecs>&s=<hexHmac>`.
const SignatureHeader = "X-Duraton-Signature"

// maxClockSkew bounds how stale a signed request may be, so a captured signature
// cannot be replayed indefinitely. 5 minutes matches Stripe and Standard Webhooks.
const maxClockSkew = 5 * time.Minute

// Exported so webhookverify can classify an inbound HMAC failure into a caller-facing
// reason; the messages themselves stay generic and reveal nothing about the secret.
var (
	ErrNoSignature  = errors.New("missing request signature")
	ErrMalformedSig = errors.New("malformed request signature")
	ErrStaleSig     = errors.New("request signature timestamp outside tolerance")
	ErrBadSignature = errors.New("request signature mismatch")
)

// HMAC signs and verifies requests with HMAC-SHA256 over `<unixSecs>.<body>`. A
// second (fallback) secret lets the signing key rotate without downtime: Sign
// always uses the primary, Verify accepts either. A signer with no secrets is a
// pass-through (dev mode), matching the Stub.
type HMAC struct {
	secrets [][]byte
	now     func() time.Time
}

// NewHMAC builds a signer from a primary secret and an optional fallback (either
// may be empty). With no non-empty secret it signs/verifies nothing.
func NewHMAC(secret, fallback string) *HMAC {
	h := &HMAC{now: time.Now}
	for _, s := range []string{secret, fallback} {
		if s != "" {
			h.secrets = append(h.secrets, []byte(s))
		}
	}
	return h
}

// Enabled reports whether the signer enforces signatures (a secret is configured).
func (h *HMAC) Enabled() bool { return len(h.secrets) > 0 }

func (h *HMAC) Sign(body []byte) (name, value string) {
	return h.SignAt(h.now().Unix(), body)
}

// SignAt signs with an explicit timestamp so a caller that also emits the timestamp
// in a sibling header (X-Duraton-Timestamp) can keep the two in lockstep.
func (h *HMAC) SignAt(t int64, body []byte) (name, value string) {
	if !h.Enabled() {
		return "", ""
	}
	return SignatureHeader, fmt.Sprintf("t=%d&s=%s", t, compute(h.secrets[0], t, body))
}

func (h *HMAC) Verify(header http.Header, body []byte) error {
	if !h.Enabled() {
		return nil
	}
	t, sig, err := parseSignature(header.Get(SignatureHeader))
	if err != nil {
		return err
	}
	if skew := h.now().Unix() - t; skew > int64(maxClockSkew/time.Second) || skew < -int64(maxClockSkew/time.Second) {
		return ErrStaleSig
	}
	for _, secret := range h.secrets {
		if hmac.Equal([]byte(compute(secret, t, body)), []byte(sig)) {
			return nil
		}
	}
	return ErrBadSignature
}

func compute(secret []byte, t int64, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(strconv.FormatInt(t, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func parseSignature(v string) (t int64, sig string, err error) {
	if v == "" {
		return 0, "", ErrNoSignature
	}
	for _, part := range strings.Split(v, "&") {
		k, val, ok := strings.Cut(part, "=")
		if !ok {
			return 0, "", ErrMalformedSig
		}
		switch k {
		case "t":
			if t, err = strconv.ParseInt(val, 10, 64); err != nil {
				return 0, "", ErrMalformedSig
			}
		case "s":
			sig = val
		}
	}
	if t == 0 || sig == "" {
		return 0, "", ErrMalformedSig
	}
	return t, sig, nil
}
