// Package secretbox seals webhook signing secrets at rest with AES-256-GCM. The
// engine holds the key (a composition-root config knob); the CLI seals a secret on
// write, the inbound source and outbound sweeper open it to sign/verify. Secrets
// must be recoverable (HMAC needs the raw key), so they are encrypted, not hashed.
package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
)

// KeyLen is the AES-256 key length in bytes.
const KeyLen = 32

var (
	// ErrKeyLen is returned when the configured key is not KeyLen bytes.
	ErrKeyLen = fmt.Errorf("secretbox: key must be %d bytes", KeyLen)
	// ErrTooShort is returned when sealed bytes are too short to hold a nonce.
	ErrTooShort = errors.New("secretbox: sealed value too short")
)

// Cipher seals and opens secrets with a fixed key.
type Cipher struct {
	aead cipher.AEAD
}

// New builds a Cipher from a KeyLen-byte key.
func New(key []byte) (*Cipher, error) {
	if len(key) != KeyLen {
		return nil, ErrKeyLen
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secretbox: new cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secretbox: new gcm: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

// Seal encrypts plaintext, returning nonce-prefixed ciphertext safe to persist.
func (c *Cipher) Seal(plaintext []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("secretbox: nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, plaintext, nil), nil
}

// Open decrypts a value produced by Seal.
func (c *Cipher) Open(sealed []byte) ([]byte, error) {
	n := c.aead.NonceSize()
	if len(sealed) < n {
		return nil, ErrTooShort
	}
	plaintext, err := c.aead.Open(nil, sealed[:n], sealed[n:], nil)
	if err != nil {
		return nil, fmt.Errorf("secretbox: open: %w", err)
	}
	return plaintext, nil
}
