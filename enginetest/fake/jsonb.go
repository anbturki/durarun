package fake

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"
)

// jsonbText renders a JSON document the way Postgres prints a jsonb value (col::text),
// which is what the payload search matches against: keys ordered shortest first then
// bytewise, one value per key (the last), ", " and ": " separators, numbers in numeric's
// text form. Input that does not parse is returned as is.
func jsonbText(raw []byte) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return string(raw)
	}
	var b strings.Builder
	writeJSONB(&b, v)
	return b.String()
}

func writeJSONB(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		fmt.Fprint(b, x)
	case json.Number:
		b.WriteString(numericText(x))
	case string:
		writeJSONBString(b, x)
	case []any:
		b.WriteByte('[')
		for i, item := range x {
			if i > 0 {
				b.WriteString(", ")
			}
			writeJSONB(b, item)
		}
		b.WriteByte(']')
	case map[string]any:
		writeJSONBObject(b, x)
	}
}

func writeJSONBObject(b *strings.Builder, obj map[string]any) {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, c string) int {
		if len(a) != len(c) {
			return len(a) - len(c)
		}
		return strings.Compare(a, c)
	})
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		writeJSONBString(b, k)
		b.WriteString(": ")
		writeJSONB(b, obj[k])
	}
	b.WriteByte('}')
}

// writeJSONBString escapes as Postgres's escape_json does: quote, backslash, the named
// control escapes, \u00xx for other control characters, everything else verbatim.
func writeJSONBString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(b, `\u%04x`, r)
				continue
			}
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
}

// numericText prints a JSON number as Postgres numeric does: the exact value with
// max(0, fraction digits - exponent) decimals, so 1.50 stays 1.50 and 1.5e1 prints 15.
func numericText(n json.Number) string {
	text := string(n)
	mantissa, exponent := text, 0
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		mantissa = text[:i]
		if _, err := fmt.Sscan(text[i+1:], &exponent); err != nil {
			return text
		}
	}
	fraction := 0
	if dot := strings.IndexByte(mantissa, '.'); dot >= 0 {
		fraction = len(mantissa) - dot - 1
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return text
	}
	return r.FloatString(max(0, fraction-exponent))
}

// likeMatcher compiles a SQL LIKE pattern (% any run, _ any one character, backslash
// escapes the next character); fold makes it ILIKE.
func likeMatcher(pattern string, fold bool) func(string) bool {
	var re strings.Builder
	re.WriteString("(?s")
	if fold {
		re.WriteString("i")
	}
	re.WriteString(")^")
	escaped := false
	for _, r := range pattern {
		switch {
		case escaped:
			re.WriteString(regexp.QuoteMeta(string(r)))
			escaped = false
		case r == '\\':
			escaped = true
		case r == '%':
			re.WriteString(".*")
		case r == '_':
			re.WriteString(".")
		default:
			re.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	re.WriteString("$")
	compiled := regexp.MustCompile(re.String())
	return compiled.MatchString
}
