// Package runnertransports picks the RunnerTransport that reaches a runner by its URL: the
// orchestrator's RunnerClient, so the orchestrator never names a kind.
package runnertransports

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Routed is a transport that reaches every runner whose URL starts with Prefix.
type Routed struct {
	Prefix    string
	Transport domain.RunnerTransport
}

// Set reaches a runner through the first Routed whose prefix its URL has, else through
// the transport that serves the rest over HTTP.
type Set struct {
	routed []Routed
	served domain.RunnerTransport
}

var _ domain.RunnerClient = (*Set)(nil)

// New refuses a set missing an engine kind, a prefix that is empty or taken, or a kind
// two transports share, so a wiring mistake fails at boot rather than at the first invoke.
func New(served domain.RunnerTransport, routed ...Routed) (*Set, error) {
	kinds := []domain.RunnerTransportKind{served.Kind()}
	var prefixes []string
	for _, r := range routed {
		if r.Prefix == "" || slices.Contains(prefixes, r.Prefix) {
			return nil, fmt.Errorf("runner transports: prefix %q is empty or taken", r.Prefix)
		}
		if slices.Contains(kinds, r.Transport.Kind()) {
			return nil, fmt.Errorf("runner transports: two adapters for kind %q", r.Transport.Kind())
		}
		prefixes = append(prefixes, r.Prefix)
		kinds = append(kinds, r.Transport.Kind())
	}
	for _, kind := range domain.RunnerTransportKinds {
		if !slices.Contains(kinds, kind) {
			return nil, fmt.Errorf("runner transports: no adapter for kind %q", kind)
		}
	}
	return &Set{routed: routed, served: served}, nil
}

func (s *Set) transportOf(url string) domain.RunnerTransport {
	for _, r := range s.routed {
		if strings.HasPrefix(url, r.Prefix) {
			return r.Transport
		}
	}
	return s.served
}

// KindOf is the kind of transport that reaches a runner at url.
func (s *Set) KindOf(url string) domain.RunnerTransportKind { return s.transportOf(url).Kind() }

func (s *Set) Invoke(ctx context.Context, namespaceID, runnerURL string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return s.transportOf(runnerURL).Invoke(ctx, namespaceID, domain.ResolvedRunner{URL: runnerURL}, req)
}
