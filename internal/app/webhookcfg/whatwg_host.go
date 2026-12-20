package webhookcfg

import (
	"net/netip"
	"strconv"
	"strings"
)

// The host and port of a special URL's authority as the WHATWG URL Standard parses them
// (https://url.spec.whatwg.org/, "Host parsing", "IPv4 parser", "port state"), for an
// authority already printable ASCII with no "@" or "%". Labels starting xn-- are checked
// as Bun and Node check them (validACELabels), not by the Standard's ASCII fast path.

const (
	portSeparator    = ':'
	ipv6Open         = '['
	ipv6Close        = ']'
	ipv4PartSep      = "."
	maxPort          = 65535
	maxIPv4Parts     = 4
	ipv4PartMax      = 255
	hexPrefixLength  = 2
	ipv4NumberCeil   = 1 << 33
	forbiddenInHosts = "<>[]^|"
)

func parseHost(authority string) (parsedHost, bool) {
	if authority[0] == ipv6Open {
		return parseIPv6Authority(authority)
	}
	name, port, _ := strings.Cut(authority, string(portSeparator))
	if !validPort(port) || name == "" || strings.ContainsAny(name, forbiddenInHosts) {
		return parsedHost{}, false
	}
	name = strings.ToLower(name)
	if !validACELabels(name) {
		return parsedHost{}, false
	}
	if !endsInANumber(name) {
		return parsedHost{name: name}, true
	}
	if !validIPv4(name) {
		return parsedHost{}, false
	}
	return parsedHost{name: name, ip: true}, true
}

func parseIPv6Authority(authority string) (parsedHost, bool) {
	end := strings.IndexByte(authority, ipv6Close)
	if end < 0 {
		return parsedHost{}, false
	}
	rest := authority[end+1:]
	if rest != "" && (rest[0] != portSeparator || !validPort(rest[1:])) {
		return parsedHost{}, false
	}
	addr, err := netip.ParseAddr(authority[1:end])
	if err != nil || !addr.Is6() || addr.Zone() != "" {
		return parsedHost{}, false
	}
	return parsedHost{name: authority[:end+1], ip: true}, true
}

func validPort(port string) bool {
	if !allDigits(port) {
		return false
	}
	trimmed := strings.TrimLeft(port, "0")
	if trimmed == "" {
		return true
	}
	n, err := strconv.Atoi(trimmed)
	return err == nil && n <= maxPort
}

func ipv4Parts(host string) []string {
	parts := strings.Split(host, ipv4PartSep)
	if parts[len(parts)-1] == "" && len(parts) > 1 {
		parts = parts[:len(parts)-1]
	}
	return parts
}

func endsInANumber(host string) bool {
	parts := strings.Split(host, ipv4PartSep)
	if parts[len(parts)-1] == "" {
		if len(parts) == 1 {
			return false
		}
		parts = parts[:len(parts)-1]
	}
	last := parts[len(parts)-1]
	if last != "" && allDigits(last) {
		return true
	}
	_, ok := ipv4Number(last)
	return ok
}

func validIPv4(host string) bool {
	parts := ipv4Parts(host)
	if len(parts) > maxIPv4Parts {
		return false
	}
	numbers := make([]uint64, 0, len(parts))
	for _, part := range parts {
		n, ok := ipv4Number(part)
		if !ok {
			return false
		}
		numbers = append(numbers, n)
	}
	for _, n := range numbers[:len(numbers)-1] {
		if n > ipv4PartMax {
			return false
		}
	}
	return numbers[len(numbers)-1] < uint64(1)<<(8*(5-len(numbers)))
}

// ipv4Number is the WHATWG IPv4 number parser: 0x for hex, a leading 0 for octal. The
// value saturates past 2^33, which every caller refuses anyway.
func ipv4Number(part string) (uint64, bool) {
	if part == "" {
		return 0, false
	}
	radix := uint64(10)
	switch {
	case len(part) >= hexPrefixLength && (part[:hexPrefixLength] == "0x" || part[:hexPrefixLength] == "0X"):
		part, radix = part[hexPrefixLength:], 16
	case len(part) >= hexPrefixLength && part[0] == '0':
		part, radix = part[1:], 8
	}
	var n uint64
	for i := range len(part) {
		digit, ok := digitValue(part[i])
		if !ok || digit >= radix {
			return 0, false
		}
		n = min(n*radix+digit, ipv4NumberCeil)
	}
	return n, true
}

func digitValue(c byte) (uint64, bool) {
	switch {
	case isASCIIDigit(c):
		return uint64(c - '0'), true
	case c >= 'a' && c <= 'f':
		return uint64(c-'a') + 10, true
	case c >= 'A' && c <= 'F':
		return uint64(c-'A') + 10, true
	default:
		return 0, false
	}
}

func allDigits(s string) bool {
	for i := range len(s) {
		if !isASCIIDigit(s[i]) {
			return false
		}
	}
	return true
}
