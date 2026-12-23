// Package signing provides HMAC-SHA256 request signing and verification behind the
// domain.Signer interface, plus a Stub that signs nothing for dev and tests.
package signing

import "github.com/anbturki/durarun/domain"

// Stub satisfies domain.Signer and signs nothing.
type Stub struct{}

func NewStub() Stub { return Stub{} }

func (Stub) Sign(_ domain.InvokeKeys, _ []byte) (name, value string) { return "", "" }
