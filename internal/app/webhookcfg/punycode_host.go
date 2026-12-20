package webhookcfg

import (
	"strings"

	"golang.org/x/net/idna"
)

const (
	acePrefix      = "xn--"
	labelSeparator = "."
)

// domainToASCII is UTS #46 ToASCII with the options the WHATWG URL Standard's domain
// parser passes when beStrict is false (https://url.spec.whatwg.org/#concept-domain-to-ascii).
var domainToASCII = idna.New(
	idna.MapForLookup(),
	idna.BidiRule(),
	idna.CheckJoiners(true),
	idna.CheckHyphens(false),
	idna.StrictDomainName(false),
	idna.Transitional(false),
	idna.VerifyDNSLength(false),
)

// validACELabels refuses a lower-cased ASCII host with an xn-- label that Bun and Node
// refuse. x/net/idna takes an empty one ("xn--"), which UTS #46 section 4 step 4 refuses.
func validACELabels(name string) bool {
	hasACE := false
	for label := range strings.SplitSeq(name, labelSeparator) {
		if !strings.HasPrefix(label, acePrefix) {
			continue
		}
		if label == acePrefix {
			return false
		}
		hasACE = true
	}
	if !hasACE {
		return true
	}
	_, err := domainToASCII.ToASCII(name)
	return err == nil
}
