// Package egress is the SSRF guard around every outbound call whose destination
// a tenant controls: a webhook delivery URL, an OAuth token endpoint, a runner's
// registered URL. It resolves, validates and dials in one step so no window
// exists between the check and the connection.
package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"syscall"
)

// ErrBlocked marks a connection refused by policy. Callers classify it
// non-retryable: the destination is structurally forbidden, so retrying cannot
// help.
var ErrBlocked = errors.New("egress blocked")

// Policy decides which outbound addresses are reachable. A public address is
// allowed; a special-purpose one is allowed only when an admin allowlisted its
// range; an instance-metadata address is never allowed.
type Policy struct {
	allow []netip.Prefix
}

// NewPolicy parses a comma-or-whitespace list of CIDRs that stay reachable
// despite falling in an otherwise-denied range: 127.0.0.0/8 for a local
// engine delivering to a co-located service, or the e2e harness. The allowlist
// cannot re-open a metadata endpoint.
func NewPolicy(cidrs string) (Policy, error) {
	var allow []netip.Prefix
	for _, c := range strings.FieldsFunc(cidrs, func(r rune) bool { return r == ',' || r == ' ' }) {
		p, err := netip.ParsePrefix(c)
		if err != nil {
			return Policy{}, fmt.Errorf("egress allow cidr %q: %w", c, err)
		}
		allow = append(allow, p.Masked())
	}
	return Policy{allow: allow}, nil
}

// NewInfrastructurePolicy returns a policy for a destination that is legitimately
// private: a runner registered at a loopback address in development, or inside a
// VPC in production. It denies only what is never a legitimate destination -
// instance metadata - and permits the rest.
//
// This is a weaker guard than NewPolicy on purpose. A runner on 10.0.0.0/8 is the
// normal deployment, so denying it would break every local install; a runner
// on 169.254.169.254 is credential theft in every deployment. Do not reach for
// this for a destination a tenant picks freely, such as a webhook URL.
func NewInfrastructurePolicy() Policy {
	return Policy{allow: []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/0"),
		netip.MustParsePrefix("::/0"),
	}}
}

// Allowed reports whether a connection to addr is permitted.
//
// Every caller must reach the prefix tables through this function, because
// netip.Prefix.Contains does not unmap IPv4-in-IPv6: it compares BitLen and
// returns false when a 128-bit ::ffff:127.0.0.1 is tested against a 32-bit
// 127.0.0.0/8, which would silently permit the address. Contains also returns
// false for any zoned address, so a zone is rejected outright rather than
// falling through the table. Both behaviours are asserted in the package tests
// because they are properties of the standard library, not of this code.
func (p Policy) Allowed(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	for _, m := range metadata {
		if m.Contains(addr) {
			return false
		}
	}
	denied := false
	for _, s := range specialPurpose {
		if s.Contains(addr) {
			denied = true
			break
		}
	}
	if !denied {
		return true
	}
	for _, a := range p.allow {
		if a.Contains(addr) {
			return true
		}
	}
	return false
}

// DialContext resolves addr, refuses the whole connection unless every resolved
// address passes, then dials a resolved address directly.
//
// Resolving and dialing in one function is what closes the DNS-rebinding window:
// the hostname is never handed to a second resolver that could answer
// differently. The dialed destination is an IP, but the TLS reference identity
// stays the hostname, because http.Transport derives SNI and certificate
// verification from the request URL rather than from this dialer. That only
// holds while callers use Transport.DialContext and leave TLSClientConfig
// .ServerName empty; DialTLSContext bypasses verification entirely.
func (p Policy) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if IsMetadataHost(host) {
		return nil, fmt.Errorf("%w: %s is an instance metadata endpoint", ErrBlocked, host)
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no address for %s", host)
	}
	for _, ip := range ips {
		if !p.Allowed(ip) {
			// Unmap for the message only: LookupNetIP("ip") reports an IPv4
			// address in 4-in-6 form, which reads as a different address.
			return nil, fmt.Errorf("%w: %s -> %s", ErrBlocked, host, ip.Unmap())
		}
	}
	// ControlContext re-checks the address the kernel is actually about to
	// connect to, independent of the loop above. Control is deliberately unset:
	// the net package ignores it whenever ControlContext is present.
	d := net.Dialer{ControlContext: p.control}
	var lastErr error
	for _, ip := range ips {
		conn, err := d.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func (p Policy) control(_ context.Context, _, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("%w: unparseable dial address %q", ErrBlocked, address)
	}
	if !p.Allowed(ap.Addr()) {
		return fmt.Errorf("%w: %s", ErrBlocked, ap.Addr())
	}
	return nil
}

// IsMetadataHost reports whether host names a known instance-metadata endpoint,
// for a write boundary that wants to refuse one before storing it.
func IsMetadataHost(host string) bool {
	h := strings.ToLower(strings.TrimRight(host, "."))
	for _, m := range metadataHosts {
		if h == m {
			return true
		}
	}
	return false
}
