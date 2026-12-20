// Package redact strips DSN credentials from connection strings and from the
// errors drivers build out of them, so neither reaches a log.
package redact

import (
	"errors"
	"net/url"
	"strings"
)

// Host returns a credential-free "host[/path]" label for a DSN, safe to log.
func Host(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "[redacted]"
	}
	return u.Host + strings.TrimSuffix(u.Path, "/")
}

// minMaskUsername guards username masking: a 1-2 char name (rare for a real account)
// could blank unrelated text and make the failure unreadable, so it is left alone.
const minMaskUsername = 3

// Err scrubs DSN credentials from err's message so a driver error that echoes the
// connection string can be logged safely. It masks every form the credentials can take:
// the verbatim DSN (replaced with its Host label), the encoded userinfo as it appears in
// the DSN, the decoded password, and the username (pgx reports user= in keyword form on a
// connect failure). Returns err unchanged (chain intact) when nothing matched. A
// common-substring secret may over-mask the message: the accepted tradeoff is security
// over cosmetics.
func Err(rawURL string, err error) error {
	if err == nil || rawURL == "" {
		return err
	}
	msg := err.Error()
	out := strings.ReplaceAll(msg, rawURL, Host(rawURL))
	if u, perr := url.Parse(rawURL); perr == nil {
		if userinfo := u.User.String(); userinfo != "" {
			out = strings.ReplaceAll(out, userinfo, "xxxxx")
		}
		if pw, ok := u.User.Password(); ok && pw != "" {
			out = strings.ReplaceAll(out, pw, "xxxxx")
		}
		if name := u.User.Username(); len(name) >= minMaskUsername {
			out = strings.ReplaceAll(out, name, "xxxxx")
		}
	}
	if out == msg {
		return err
	}
	return errors.New(out)
}
