package standalone

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"path"
	"strings"

	"github.com/anbturki/durarun/internal/adapter/connectgw"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/apikeys"
	"github.com/anbturki/durarun/internal/problem"
)

// PublicBase is where the standalone engine serves its API, the path clients are given.
const PublicBase = "/workflows/v1"

const (
	connectPath  = PublicBase + "/connect"
	eventsPath   = PublicBase + "/events"
	codeNotFound = "not_found"
	codeNoKey    = "unauthenticated"
	codeBadBody  = "bad_request"
	jsonType     = "application/json"
)

// Front serves the public API over the engine's handlers: the key a request carries
// names its namespace, never a path or a body.
type Front struct {
	keys     *apikeys.Keyring
	internal http.Handler
	connect  http.Handler
}

// NewFront serves internal's liveness and contract, and connect's cached readiness and
// sockets, at the public paths.
func NewFront(keys *apikeys.Keyring, internal, connect http.Handler) *Front {
	return &Front{keys: keys, internal: internal, connect: connect}
}

func (f *Front) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/healthz":
		f.internal.ServeHTTP(w, r)
	case r.URL.Path == httpserver.ReadinessPath:
		f.connect.ServeHTTP(w, r)
	case !isPublicPath(r.URL.Path):
		problem.Write(w, codeNotFound)
	default:
		f.serveCalled(w, r)
	}
}

// isPublicPath holds a key to what its namespace holds: never the namespace's own
// lifecycle, which the configuration and the database manage.
func isPublicPath(p string) bool {
	isClean := path.Clean(p) == p
	rest, under := strings.CutPrefix(p, PublicBase)
	return isClean && under && strings.HasPrefix(rest, "/") && !httpserver.IsLifecyclePath(rest)
}

func (f *Front) serveCalled(w http.ResponseWriter, r *http.Request) {
	key := apikeys.KeyOf(r)
	caller, known := f.keys.Caller(key)
	if !known {
		problem.Write(w, codeNoKey)
		return
	}
	forward := r.Clone(r.Context())
	forward.Header.Del(apikeys.APIKeyHeader)
	forward.Header.Set("Authorization", "Bearer "+key)
	if r.URL.Path == connectPath {
		rewrite(forward, connectgw.ConnectPath)
		f.connect.ServeHTTP(w, forward)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, PublicBase)
	rewrite(forward, httpserver.NamespacePath(caller.NamespaceID)+rest)
	if r.Method == http.MethodPost && r.URL.Path == eventsPath {
		f.sendEvents(w, forward)
		return
	}
	f.internal.ServeHTTP(w, forward)
}

func rewrite(r *http.Request, to string) {
	r.URL.Path = to
	r.URL.RawPath = ""
	r.RequestURI = r.URL.RequestURI()
}

// sendEvents takes one event or a list, as clients send them, in the contract's
// {"events": [...]} body; one event is answered with its own outcome.
func (f *Front) sendEvents(w http.ResponseWriter, r *http.Request) {
	body := bufio.NewReader(r.Body)
	first, err := firstByteOf(body)
	if err != nil {
		problem.Write(w, codeBadBody)
		return
	}
	isOne := first == '{'
	r.Body = io.NopCloser(io.MultiReader(strings.NewReader(`{"events":`+openerOf(isOne)), body, strings.NewReader(closerOf(isOne)+`}`)))
	r.ContentLength = -1
	r.Header.Del("Content-Length")
	if !isOne {
		f.internal.ServeHTTP(w, r)
		return
	}
	answer := &bufferedAnswer{header: http.Header{}, status: http.StatusOK}
	f.internal.ServeHTTP(answer, r)
	answer.writeOne(w)
}

func firstByteOf(body *bufio.Reader) (byte, error) {
	for {
		b, err := body.ReadByte()
		if err != nil {
			return 0, err
		}
		if !isJSONSpace(b) {
			return b, body.UnreadByte()
		}
	}
}

func isJSONSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func openerOf(isOne bool) string {
	if isOne {
		return "["
	}
	return ""
}

func closerOf(isOne bool) string {
	if isOne {
		return "]"
	}
	return ""
}

type bufferedAnswer struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (b *bufferedAnswer) Header() http.Header         { return b.header }
func (b *bufferedAnswer) WriteHeader(status int)      { b.status = status }
func (b *bufferedAnswer) Write(p []byte) (int, error) { return b.body.Write(p) }

// writeOne answers the one outcome of a list of one; any other answer passes as it came.
func (b *bufferedAnswer) writeOne(w http.ResponseWriter) {
	maps.Copy(w.Header(), b.header)
	out := b.body.Bytes()
	var sent struct {
		Data []json.RawMessage `json:"data"`
	}
	isOneOutcome := b.status < http.StatusMultipleChoices && json.Unmarshal(out, &sent) == nil && len(sent.Data) == 1
	if isOneOutcome {
		out = sent.Data[0]
		w.Header().Set("Content-Type", jsonType)
		w.Header().Del("Content-Length")
	}
	w.WriteHeader(b.status)
	_, _ = w.Write(out)
}
