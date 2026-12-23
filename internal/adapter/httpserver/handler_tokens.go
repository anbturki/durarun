package httpserver

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/waittokens"
)

// tokenSecretBytes is the callback secret's entropy: 256 bits.
const tokenSecretBytes = 32

// maxRunLifetime is the longest any run lives, a year: the bound on a token's wait and,
// for a namespace with no maxRunDuration, on a start's delay.
const maxRunLifetime = 365 * 24 * time.Hour

const tokenRunUnknown = "runId names no run in this namespace."

type createTokenRequest struct {
	TimeoutSeconds int64           `json:"timeoutSeconds"`
	Data           json.RawMessage `json:"data,omitempty"`
	DedupeID       string          `json:"dedupeId,omitempty"`
	RunID          *string         `json:"runId,omitempty"`
}

type completeTokenRequest struct {
	Data json.RawMessage `json:"data,omitempty"`
}

type tokenDTO struct {
	ID          string          `json:"id"`
	Status      string          `json:"status"`
	ExpiresAt   string          `json:"expiresAt"`
	RunID       *string         `json:"runId"`
	CompletedAt *string         `json:"completedAt"`
	Data        json.RawMessage `json:"data,omitempty"`
}

// createdTokenDTO is the one answer that carries the secret; the engine keeps only its hash.
type createdTokenDTO struct {
	tokenDTO
	Secret string `json:"secret"`
}

func toTokenDTO(t domain.WaitToken) tokenDTO {
	var completed *string
	if t.CompletedAt != nil {
		at := t.CompletedAt.UTC().Format(time.RFC3339Nano)
		completed = &at
	}
	return tokenDTO{
		ID: t.ID, Status: string(t.Status), ExpiresAt: t.ExpiresAt.UTC().Format(time.RFC3339Nano),
		RunID: t.RunID, CompletedAt: completed, Data: t.Data,
	}
}

func handleCreateToken(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req createTokenRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		timeout := time.Duration(req.TimeoutSeconds) * time.Second
		if timeout <= 0 || timeout > maxRunLifetime {
			WriteError(w, Unprocessable("timeoutSeconds must be between 1 and 31536000."))
			return
		}
		if err := validateDedupeID(req.DedupeID); err != nil {
			WriteError(w, err)
			return
		}
		if err := checkTokenRun(r.Context(), d, req.RunID); err != nil {
			WriteError(w, err)
			return
		}
		if refuseSuspended(w, r, d) || refusePayload(w, r, d, req.Data) {
			return
		}
		secret, hash := newTokenSecret()
		token, deduped, err := d.TokenIssuer.Create(r.Context(), domain.WaitToken{
			ID: d.IDs.NewID(), NamespaceID: NamespaceOf(r), SecretHash: hash,
			ExpiresAt: d.Now().Add(timeout), Data: req.Data, RunID: req.RunID,
		}, req.DedupeID)
		if err != nil {
			WriteError(w, err)
			return
		}
		if deduped {
			writeDeduped(w)
			return
		}
		WriteJSON(w, http.StatusCreated, createdTokenDTO{tokenDTO: toTokenDTO(token), Secret: secret})
	}
}

// checkTokenRun reads another namespace's run as unknown, so the answer never reveals it
// exists. A NUL is refused before the lookup: Postgres text cannot hold it.
func checkTokenRun(ctx context.Context, d Deps, runID *string) error {
	if runID == nil {
		return nil
	}
	if strings.ContainsRune(*runID, '\x00') {
		return Unprocessable(tokenRunUnknown)
	}
	_, err := ownedRun(ctx, d, *runID)
	if errors.Is(err, domain.ErrRunNotFound) {
		return Unprocessable(tokenRunUnknown)
	}
	return err
}

func newTokenSecret() (string, [32]byte) {
	raw := make([]byte, tokenSecretBytes)
	_, _ = rand.Read(raw)
	secret := base64.RawURLEncoding.EncodeToString(raw)
	return secret, sha256.Sum256([]byte(secret))
}

func handleGetToken(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, err := d.WaitTokens.GetWaitToken(r.Context(), NamespaceOf(r), r.PathValue("id"))
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, toTokenDTO(token))
	}
}

func handleListTokens(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		status := domain.TokenStatus(q.Get("status"))
		if status != "" && !status.Valid() {
			WriteError(w, clientErr("status is not one of the token statuses"))
			return
		}
		after, err := decodeKeyset(q.Get("cursor"))
		if err != nil {
			WriteError(w, err)
			return
		}
		var from *domain.WaitToken
		if after != nil {
			from = &domain.WaitToken{ID: after.ID, CreatedAt: after.At}
		}
		limit := ParseLimit(q.Get("limit"))
		tokens, err := d.WaitTokens.ListWaitTokens(r.Context(), NamespaceOf(r), status, from, limit+1)
		if err != nil {
			WriteError(w, err)
			return
		}
		next := ""
		if len(tokens) > limit {
			tokens = tokens[:limit]
			last := tokens[len(tokens)-1]
			next = encodeKeyset(keyset{At: last.CreatedAt, ID: last.ID})
		}
		out := make([]tokenDTO, 0, len(tokens))
		for _, token := range tokens {
			out = append(out, toTokenDTO(token))
		}
		WritePage(w, out, next)
	}
}

func handleCompleteToken(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req completeTokenRequest
		if !DecodeBody(w, r, &req) {
			return
		}
		if _, err := d.WaitTokens.GetWaitToken(r.Context(), NamespaceOf(r), r.PathValue("id")); err != nil {
			WriteError(w, err)
			return
		}
		if refuseSuspended(w, r, d) || refusePayload(w, r, d, req.Data) {
			return
		}
		token, err := d.TokenCompleter.Complete(r.Context(), waittokens.Ref{NamespaceID: NamespaceOf(r), ID: r.PathValue("id")}, req.Data)
		answerCompletion(w, token, err)
	}
}

func answerCompletion(w http.ResponseWriter, token domain.WaitToken, err error) {
	if err != nil {
		WriteError(w, err)
		return
	}
	WriteToken(w, token)
}

// WriteToken answers a wait token as the token routes do.
func WriteToken(w http.ResponseWriter, token domain.WaitToken) {
	WriteJSON(w, http.StatusOK, toTokenDTO(token))
}

// refusePayload answers 413 for data above the namespace's event payload limit.
func refusePayload(w http.ResponseWriter, r *http.Request, d Deps, data json.RawMessage) bool {
	return RefusePayloadIn(w, r, d, NamespaceOf(r), data)
}

// RefusePayloadIn is refusePayload for a namespace the request path does not name.
func RefusePayloadIn(w http.ResponseWriter, r *http.Request, d Deps, namespaceID string, data json.RawMessage) bool {
	if len(data) == 0 {
		return false
	}
	limit, err := payloadLimit(r, d, namespaceID)
	if err != nil {
		WriteError(w, err)
		return true
	}
	tooLarge := payloadTooLarge(limit, data)
	if tooLarge {
		WriteError(w, domain.ErrPayloadTooLarge)
	}
	return tooLarge
}

// payloadLimit is the namespace's event payload limit in bytes; 0 is none.
func payloadLimit(r *http.Request, d Deps, namespaceID string) (int, error) {
	if d.Namespaces == nil {
		return 0, nil
	}
	ns, err := d.Namespaces.Namespace(r.Context(), namespaceID)
	if err != nil {
		return 0, err
	}
	return ns.Limits.MaxEventPayloadBytes, nil
}

func payloadTooLarge(limit int, data json.RawMessage) bool {
	return limit > 0 && len(data) > limit
}
