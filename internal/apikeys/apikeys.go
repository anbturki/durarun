// Package apikeys admits callers of a standalone engine by the API keys its configuration
// names, each reaching one namespace. Keys are kept only as SHA-256 digests.
package apikeys

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/anbturki/durarun/internal/adapter/httpserver"
)

// Prefix starts every key, so a leaked one is recognisable in a scan.
const Prefix = "drk_"

const bearerPrefix = "Bearer "

var (
	keyPattern       = regexp.MustCompile(`^` + Prefix + `[A-Za-z0-9_-]{32,256}$`)
	namespacePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

	errUnknownKey   = errors.New("apikeys: unknown key")
	errNoKeys       = errors.New("no API key is configured")
	errKeyFormat    = errors.New("a key is " + Prefix + " and 32 to 256 letters, digits, - or _")
	errNamespace    = errors.New("a namespace is 1 to 63 lowercase letters, digits, - or _, starting with a letter or digit")
	errEntryFormat  = errors.New("an entry is namespace=key")
	errDuplicateKey = errors.New("a key is named twice")
)

type entry struct {
	digest    [sha256.Size]byte
	id        string
	namespace string
}

// Keyring holds the configured keys. Every lookup compares against every key in
// constant time, so neither a match nor its position shows in the timing.
type Keyring struct {
	mu      sync.RWMutex
	entries []entry
}

// Parse reads entries of namespace=key separated by commas or new lines, refusing
// an empty list, a malformed entry or a key named twice. Errors never carry a key.
func Parse(raw string) (*Keyring, error) {
	ring := &Keyring{}
	fields := strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' })
	for i, field := range fields {
		namespace, key, ok := strings.Cut(strings.TrimSpace(field), "=")
		if !ok {
			return nil, fmt.Errorf("entry %d: %w", i+1, errEntryFormat)
		}
		if _, err := ring.Add(strings.TrimSpace(namespace), strings.TrimSpace(key)); err != nil {
			return nil, fmt.Errorf("entry %d: %w", i+1, err)
		}
	}
	if ring.Len() == 0 {
		return nil, errNoKeys
	}
	return ring, nil
}

// Add admits key for namespace and answers the key's id: a digest prefix, safe to log.
func (k *Keyring) Add(namespace, key string) (string, error) {
	if !namespacePattern.MatchString(namespace) {
		return "", errNamespace
	}
	if !keyPattern.MatchString(key) {
		return "", errKeyFormat
	}
	digest := sha256.Sum256([]byte(key))
	k.mu.Lock()
	defer k.mu.Unlock()
	if _, found := k.lookupLocked(digest); found {
		return "", errDuplicateKey
	}
	added := entry{digest: digest, id: "key_" + hex.EncodeToString(digest[:8]), namespace: namespace}
	k.entries = append(k.entries, added)
	return added.id, nil
}

// Len is how many keys the ring holds.
func (k *Keyring) Len() int {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return len(k.entries)
}

// Namespaces are the namespaces the keys reach, each once, in the order first named.
func (k *Keyring) Namespaces() []string {
	k.mu.RLock()
	defer k.mu.RUnlock()
	seen := map[string]bool{}
	var namespaces []string
	for _, e := range k.entries {
		if !seen[e.namespace] {
			seen[e.namespace] = true
			namespaces = append(namespaces, e.namespace)
		}
	}
	return namespaces
}

func (k *Keyring) lookup(key string) (entry, bool) {
	digest := sha256.Sum256([]byte(key))
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.lookupLocked(digest)
}

func (k *Keyring) lookupLocked(digest [sha256.Size]byte) (entry, bool) {
	var found entry
	matched := 0
	for _, e := range k.entries {
		if subtle.ConstantTimeCompare(e.digest[:], digest[:]) == 1 {
			found, matched = e, 1
		}
	}
	return found, matched == 1
}

// Verify implements the internal listener's caller check: the key reaches its namespace.
func (k *Keyring) Verify(raw string, _ time.Time) (httpserver.Caller, error) {
	e, ok := k.lookup(raw)
	if !ok {
		return httpserver.Caller{}, errUnknownKey
	}
	return httpserver.Caller{Subject: e.id, NamespaceID: e.namespace}, nil
}

// Admit implements the connect listener's admission: a dial carries its key as a bearer
// credential and is admitted into the key's namespace.
func (k *Keyring) Admit(r *http.Request) (string, string, bool) {
	raw, hasScheme := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
	if !hasScheme || raw == "" {
		return "", "", false
	}
	e, ok := k.lookup(raw)
	if !ok {
		return "", "", false
	}
	return e.namespace, e.id, true
}

// APIKeyHeader is the header a client sends its key in; a bearer credential is taken too.
const APIKeyHeader = "apikey"

// KeyOf is the key a request carries: its apikey header, else its bearer credential.
func KeyOf(r *http.Request) string {
	if key := r.Header.Get(APIKeyHeader); key != "" {
		return key
	}
	raw, _ := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
	return raw
}

// Caller is the key's id and namespace, false for a key the ring does not hold.
func (k *Keyring) Caller(key string) (httpserver.Caller, bool) {
	if key == "" {
		return httpserver.Caller{}, false
	}
	e, ok := k.lookup(key)
	if !ok {
		return httpserver.Caller{}, false
	}
	return httpserver.Caller{Subject: e.id, NamespaceID: e.namespace}, true
}
