package webhookcfg

import (
	"strings"

	"github.com/anbturki/durarun/internal/egress"
)

// URLRefusal is why an endpoint URL is refused when it is written, the first rule that
// fails in URLRefusals order; "" takes it. Closed set, held to
// conformance/webhook-urls.json.
type URLRefusal string

const (
	URLTooLong    URLRefusal = "too_long"
	URLMalformed  URLRefusal = "malformed"
	URLScheme     URLRefusal = "scheme"
	URLUserinfo   URLRefusal = "userinfo"
	URLFragment   URLRefusal = "fragment"
	URLHostDenied URLRefusal = "host_denied"
)

var URLRefusals = []URLRefusal{URLTooLong, URLMalformed, URLScheme, URLUserinfo, URLFragment, URLHostDenied}

// URLMaxLength counts UTF-16 code units, as the embedder's rule does.
const URLMaxLength = 2048

// URLPolicy is the admin's part of the rule: AllowHTTP takes http for receivers on its
// own network.
type URLPolicy struct {
	AllowHTTP bool
}

const (
	schemeHTTPS        = "https"
	schemeHTTP         = "http"
	authorityMarker    = "://"
	userinfoSeparator  = "@"
	percentSign        = "%"
	fragmentSeparator  = "#"
	authorityEnd       = "/?#"
	loopbackName       = "localhost"
	loopbackNameSuffix = "." + loopbackName
)

// URLRefusalOf is the write-time rule for an endpoint URL (OWASP SSRF Prevention, Standard
// Webhooks "Enforcing HTTPS"), the SDK rule's engine copy, pinned by
// conformance/webhook-urls.json. Go's net/url keeps 0x7f.1, 2130706433 and 10.1 as names, so the host
// is read as the WHATWG URL Standard reads it; every address is checked again at dial.
func URLRefusalOf(raw string, policy URLPolicy) URLRefusal {
	if utf16Length(raw) > URLMaxLength {
		return URLTooLong
	}
	scheme, ok := schemeOf(raw)
	if !printableASCII(raw) || !ok {
		return URLMalformed
	}
	if !schemeAllowed(strings.ToLower(scheme), policy) {
		return URLScheme
	}
	authority, ok := authorityOf(raw, scheme)
	if !ok || strings.Contains(authority, percentSign) {
		return URLMalformed
	}
	if strings.Contains(authority, userinfoSeparator) {
		return URLUserinfo
	}
	host, ok := parseHost(authority)
	if !ok {
		return URLMalformed
	}
	if strings.Contains(raw, fragmentSeparator) {
		return URLFragment
	}
	if hostDenied(host) {
		return URLHostDenied
	}
	return ""
}

func utf16Length(s string) int {
	n := 0
	for _, r := range s {
		n++
		if r > 0xFFFF {
			n++
		}
	}
	return n
}

// printableASCII refuses a backslash too: WHATWG reads it as "/" and drops tabs and
// newlines, which net/url does not, so the engine could dial a host the rule never saw.
func printableASCII(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c < '!' || c > '~' || c == '\\' {
			return false
		}
	}
	return true
}

func schemeOf(s string) (string, bool) {
	end := strings.IndexByte(s, ':')
	if end < 1 || !isASCIILetter(s[0]) {
		return "", false
	}
	for i := 1; i < end; i++ {
		c := s[i]
		if !isASCIILetter(c) && !isASCIIDigit(c) && c != '+' && c != '.' && c != '-' {
			return "", false
		}
	}
	return s[:end], true
}

func schemeAllowed(scheme string, policy URLPolicy) bool {
	return scheme == schemeHTTPS || (policy.AllowHTTP && scheme == schemeHTTP)
}

func authorityOf(s, scheme string) (string, bool) {
	rest, ok := strings.CutPrefix(s[len(scheme):], authorityMarker)
	if !ok {
		return "", false
	}
	if end := strings.IndexAny(rest, authorityEnd); end >= 0 {
		rest = rest[:end]
	}
	return rest, rest != ""
}

// parsedHost is the host as WHATWG serializes it, and whether it is an IP literal.
type parsedHost struct {
	name string
	ip   bool
}

func hostDenied(h parsedHost) bool {
	if h.ip {
		return true
	}
	name := strings.TrimRight(h.name, ".")
	if name == loopbackName || strings.HasSuffix(name, loopbackNameSuffix) {
		return true
	}
	return egress.IsMetadataHost(name)
}

func isASCIILetter(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }
