package egress

import "net/netip"

// The deny set is derived from the two IANA Special-Purpose Address Registries
// (created by RFC 6890), read 2026-08-23 with a registry timestamp of 2025-10-09,
// collapsed so a parent prefix subsumes its children. Go's net predicates cover
// only 7 of the 50 records, which is why this table exists rather than a call to
// IsLoopback/IsPrivate/IsLinkLocal.
//
// Two entries below are deliberately NOT from either registry and must not be
// removed by a future reconciliation against IANA:
//   - 168.63.129.16/32 is Azure's WireServer. It is a globally routable public
//     address, so no range predicate catches it.
//   - 224.0.0.0/4 and ff00::/8 are multicast, which lives in the separate IANA
//     multicast registries (RFC 5771, RFC 4291 section 2.7).
//
// 100.64.0.0/10 (RFC 6598 CGNAT) earns its place twice over: it is in the
// registry, and Alibaba Cloud's instance metadata address 100.100.100.200 sits
// inside it. Note the cost: this range is also Tailscale's and some ISPs' CGNAT,
// so a legitimate destination there needs an explicit allowlist entry.
//
// 6to4 (2002::/16), Teredo (2001::/23) and NAT64 (64:ff9b::/96, 64:ff9b:1::/48)
// are denied as whole prefixes rather than decoded. Decoding is where the bugs
// live - NAT64 embeds IPv4 at six possible offsets and Teredo XORs the client
// address with all-ones - and decoding is only needed to *allow* traffic through
// them, which we never do.
var specialPurposeCIDRs = []string{
	// IPv4, IANA IPv4 Special-Purpose Address Registry.
	"0.0.0.0/8",        // RFC 791, "this network"
	"10.0.0.0/8",       // RFC 1918
	"100.64.0.0/10",    // RFC 6598, shared address space (CGNAT)
	"127.0.0.0/8",      // RFC 1122, loopback
	"169.254.0.0/16",   // RFC 3927, link local; holds most cloud metadata
	"172.16.0.0/12",    // RFC 1918
	"192.0.0.0/24",     // RFC 6890, IETF protocol assignments
	"192.0.2.0/24",     // RFC 5737, TEST-NET-1
	"192.31.196.0/24",  // RFC 7535, AS112-v4
	"192.52.193.0/24",  // RFC 7450, AMT
	"192.88.99.0/24",   // RFC 7526, deprecated 6to4 relay anycast
	"192.168.0.0/16",   // RFC 1918
	"192.175.48.0/24",  // RFC 7534, direct delegation AS112
	"198.18.0.0/15",    // RFC 2544, benchmarking
	"198.51.100.0/24",  // RFC 5737, TEST-NET-2
	"203.0.113.0/24",   // RFC 5737, TEST-NET-3
	"240.0.0.0/4",      // RFC 1112, reserved; subsumes 255.255.255.255/32
	"224.0.0.0/4",      // RFC 5771, multicast (separate registry)
	"168.63.129.16/32", // Azure WireServer (no registry; globally routable)

	// IPv6, IANA IPv6 Special-Purpose Address Registry.
	"::/128",            // RFC 4291, unspecified
	"::1/128",           // RFC 4291, loopback
	"::ffff:0:0/96",     // RFC 4291, IPv4-mapped; belt-and-braces after Unmap
	"64:ff9b::/96",      // RFC 6052, NAT64 well-known prefix
	"64:ff9b:1::/48",    // RFC 8215, NAT64
	"100::/64",          // RFC 6666, discard-only
	"100:0:0:1::/64",    // RFC 9780, dummy prefix
	"2001::/23",         // RFC 2928, IETF protocol assignments; subsumes Teredo 2001::/32
	"2001:2::/48",       // RFC 5180, benchmarking
	"2001:10::/28",      // RFC 4843, deprecated ORCHID
	"2001:20::/28",      // RFC 7343, ORCHIDv2
	"2001:30::/28",      // RFC 9374, DRIP DETs
	"2001:db8::/32",     // RFC 3849, documentation
	"2002::/16",         // RFC 3056, 6to4
	"2620:4f:8000::/48", // RFC 7534, direct delegation AS112
	"3fff::/20",         // RFC 9637, documentation
	"5f00::/16",         // RFC 9602, SRv6 SIDs
	"fc00::/7",          // RFC 4193, unique local
	"fe80::/10",         // RFC 4291, link local unicast
	"ff00::/8",          // RFC 4291, multicast (separate registry)
}

// Instance-metadata endpoints, denied unconditionally: an admin allowlist can
// re-open a private range for a co-located service, but never these. Reaching one
// is credential theft, never a legitimate delivery. Verified against each vendor's
// own documentation on 2026-08-23.
//
// The addresses inside 169.254.0.0/16 and fc00::/7 are already covered by the
// table above; they are repeated here so the unconditional deny survives an
// an admin allowlisting the enclosing range, which production does today.
var metadataCIDRs = []string{
	"169.254.169.254/32", // AWS IMDS, GCP, Azure IMDS, DigitalOcean, Oracle
	"169.254.170.2/32",   // AWS ECS task IAM roles
	"169.254.170.23/32",  // AWS EKS Pod Identity
	"fd00:ec2::254/128",  // AWS IMDS over IPv6
	"fd20:ce::254/128",   // GCP metadata over IPv6
	"168.63.129.16/32",   // Azure WireServer
	"100.100.100.200/32", // Alibaba Cloud ECS metadata
}

// Hostnames that resolve to a metadata endpoint. The IP check is the real
// boundary; these are refused early so an obvious attempt fails with a clear
// error rather than a DNS lookup.
var metadataHosts = []string{
	"metadata.google.internal",
	"metadata.goog",
	"metadata.amazonaws.com",
}

func mustParsePrefixes(cidrs []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(cidrs))
	for _, c := range cidrs {
		p, err := netip.ParsePrefix(c)
		if err != nil {
			panic("egress: bad built-in prefix " + c + ": " + err.Error())
		}
		out = append(out, p.Masked())
	}
	return out
}

var (
	specialPurpose = mustParsePrefixes(specialPurposeCIDRs)
	metadata       = mustParsePrefixes(metadataCIDRs)
)
