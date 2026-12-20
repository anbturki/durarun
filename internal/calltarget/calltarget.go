// Package calltarget judges where a service may send its bearer call tokens: the
// embedder's internal listener, reached over TLS, on loopback, or on a host the
// settings name as a private plaintext network.
package calltarget

import (
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

const (
	schemeHTTPS   = "https"
	schemeHTTP    = "http"
	localhostName = "localhost"
)

// IsSafe: base is an origin alone (no user, query or fragment), over https, or over http
// to loopback or one of plaintextHosts.
func IsSafe(base *url.URL, plaintextHosts []string) bool {
	hasOnlyOrigin := base.Host != "" && base.User == nil && base.RawQuery == "" && base.Fragment == "" && !base.ForceQuery
	if !hasOnlyOrigin {
		return false
	}
	host := strings.ToLower(base.Hostname())
	switch base.Scheme {
	case schemeHTTPS:
		return true
	case schemeHTTP:
		return isLoopbackHost(host) || slices.Contains(lowered(plaintextHosts), host)
	}
	return false
}

func isLoopbackHost(host string) bool {
	if host == localhostName {
		return true
	}
	address := net.ParseIP(host)
	return address != nil && address.IsLoopback()
}

func lowered(hosts []string) []string {
	out := make([]string, 0, len(hosts))
	for _, host := range hosts {
		out = append(out, strings.ToLower(host))
	}
	return out
}

// DirectTransport is the default transport without its proxy: HTTP_PROXY and HTTPS_PROXY
// never see, or get to send elsewhere, the call token.
func DirectTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return transport
}
