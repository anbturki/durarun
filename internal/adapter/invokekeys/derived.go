// Package invokekeys resolves the HMAC key that signs an outbound HTTP runner invoke. The
// HTTP runner client is reserved for runners the deployment hosts itself.
package invokekeys

import (
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/anbturki/durarun/domain"
)

// ErrNoSigningKey refuses to resolve a key when the install has no signing key: an invoke
// to an HTTP runner is never sent unsigned.
var ErrNoSigningKey = errors.New("no signing key is configured")

// Derived implements domain.InvokeKeyResolver with one key per namespace: HKDF-SHA256
// (RFC 5869) over the install's signing key, the info prefix and namespace id as info. A signature made
// for one namespace therefore never verifies under another's key, whatever path it is
// replayed on. The fallback key, set during a rotation, gives the previous key.
type Derived struct {
	info     string
	secret   []byte
	fallback []byte
}

var _ domain.InvokeKeyResolver = Derived{}

func NewDerived(info string, secret, fallback []byte) Derived {
	return Derived{info: info, secret: secret, fallback: fallback}
}

func (d Derived) InvokeKeys(_ context.Context, namespaceID, _ string) (domain.InvokeKeys, error) {
	if len(d.secret) == 0 {
		return domain.InvokeKeys{}, ErrNoSigningKey
	}
	current, err := derive(d.secret, d.info+namespaceID)
	if err != nil {
		return domain.InvokeKeys{}, err
	}
	keys := domain.InvokeKeys{Current: current, Versioned: true}
	if len(d.fallback) == 0 {
		return keys, nil
	}
	if keys.Previous, err = derive(d.fallback, d.info+namespaceID); err != nil {
		return domain.InvokeKeys{}, err
	}
	return keys, nil
}

func derive(secret []byte, info string) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, secret, nil, info, sha256.Size)
	if err != nil {
		return nil, fmt.Errorf("derive invoke key: %w", err)
	}
	return key, nil
}
