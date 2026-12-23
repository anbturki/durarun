// Package waittokens issues and completes wait tokens: the token's
// status and the reserved event its waiting run wakes on.
package waittokens

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/app/dedupe"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/protocol"
)

// Store keeps wait tokens. The sql store satisfies it.
type Store interface {
	dedupe.Gate
	CreateWaitToken(ctx context.Context, t domain.WaitToken) (domain.WaitToken, error)
	GetWaitToken(ctx context.Context, namespaceID, id string) (domain.WaitToken, error)
	WaitTokenBySecret(ctx context.Context, secretHash [32]byte) (domain.WaitToken, error)
	CompleteWaitToken(ctx context.Context, namespaceID, id string, secretHash *[32]byte, data json.RawMessage) (domain.WaitToken, error)
}

// Ingestor records the wake event. *ingest.Ingestor satisfies it.
type Ingestor interface {
	Ingest(ctx context.Context, namespaceID string, req protocol.EventRequest) (ingest.Result, error)
}

// Webhooks sends the completion to the endpoints subscribed to it:
// *webhookdelivery.Notifier.
type Webhooks interface {
	Notify(ctx context.Context, ev domain.WebhookEvent) error
}

type Deps struct {
	Store    Store
	Ingestor Ingestor
	// Webhooks may be nil: no endpoint is sent the completion.
	Webhooks Webhooks
	Clock    domain.Clock
	// Log records a dedupe claim that could not be given back; nil skips it.
	Log *slog.Logger
}

type Service struct{ deps Deps }

func New(d Deps) *Service { return &Service{deps: d} }

// Ref names a token by namespace and id, or by its secret's hash alone.
type Ref struct {
	NamespaceID string
	ID          string
	SecretHash  *[32]byte
}

func tokenDedupeScope(namespaceID string) string { return "token:" + namespaceID }

// Create issues the token, once per dedupeID within domain.DefaultDedupeWindow: a resend
// answers deduped and issues none, since the first token's secret is never kept to give
// back.
func (s *Service) Create(ctx context.Context, token domain.WaitToken, dedupeID string) (created domain.WaitToken, deduped bool, err error) {
	claim := dedupe.Claim{Scope: tokenDedupeScope(token.NamespaceID), ID: dedupeID}
	deduped, err = dedupe.Once(ctx, s.deps.Store, s.deps.Clock, s.deps.Log, claim, func() error {
		var createErr error
		created, createErr = s.deps.Store.CreateWaitToken(ctx, token)
		return createErr
	})
	return created, deduped, err
}

// completedData is the reserved event's data a waiting run matches on.
type completedData struct {
	TokenID string                  `json:"tokenId"`
	Outcome domain.TokenWaitOutcome `json:"outcome"`
	Data    json.RawMessage         `json:"data,omitempty"`
}

// Complete completes a waiting token and records the event its run wakes on.
//
// The two writes cannot share one transaction: the wake also enqueues runs on the queue
// port, which may be Redis. So the wake event carries the token id as its dedupe id, and
// the dedupe claim is the record that the wake was sent: ingest takes it only once the
// wake went through and gives it back on failure. A completion that finds the token
// already completed sends the wake again; when the claim is held the wake was sent
// before and the answer is token_not_waiting, as for any second completion.
func (s *Service) Complete(ctx context.Context, ref Ref, data json.RawMessage) (domain.WaitToken, error) {
	token, err := s.deps.Store.CompleteWaitToken(ctx, ref.NamespaceID, ref.ID, ref.SecretHash, data)
	if errors.Is(err, domain.ErrTokenNotWaiting) {
		return s.resendWake(ctx, ref)
	}
	if err != nil {
		return domain.WaitToken{}, err
	}
	if _, err := s.wake(ctx, token); err != nil {
		return domain.WaitToken{}, err
	}
	return token, nil
}

func (s *Service) resendWake(ctx context.Context, ref Ref) (domain.WaitToken, error) {
	token, err := s.lookup(ctx, ref)
	if err != nil {
		return domain.WaitToken{}, err
	}
	if !s.wakeMayBePending(token) {
		return domain.WaitToken{}, domain.ErrTokenNotWaiting
	}
	res, err := s.wake(ctx, token)
	if err != nil {
		return domain.WaitToken{}, err
	}
	if res.Deduped {
		return domain.WaitToken{}, domain.ErrTokenNotWaiting
	}
	return token, nil
}

// wakeMayBePending is a completed token whose wake's dedupe claim, had it been taken,
// would still be held: past the window a resend could no longer tell a sent wake from
// a lost one.
func (s *Service) wakeMayBePending(token domain.WaitToken) bool {
	if token.Status != domain.TokenCompleted || token.CompletedAt == nil {
		return false
	}
	return s.deps.Clock.Now().Before(token.CompletedAt.Add(domain.DefaultDedupeWindow))
}

func (s *Service) lookup(ctx context.Context, ref Ref) (domain.WaitToken, error) {
	if ref.SecretHash != nil {
		return s.deps.Store.WaitTokenBySecret(ctx, *ref.SecretHash)
	}
	return s.deps.Store.GetWaitToken(ctx, ref.NamespaceID, ref.ID)
}

// wake runs detached from the caller: a caller that hangs up after the token completed
// must not leave the wake half sent.
func (s *Service) wake(ctx context.Context, token domain.WaitToken) (ingest.Result, error) {
	data, err := json.Marshal(completedData{TokenID: token.ID, Outcome: domain.TokenWaitCompleted, Data: token.Data})
	if err != nil {
		return ingest.Result{}, err
	}
	ctx = context.WithoutCancel(ctx)
	res, err := s.deps.Ingestor.Ingest(ctx, token.NamespaceID, protocol.EventRequest{
		Name: domain.TokenCompletedEvent, Data: data, DedupeID: token.ID,
	})
	if err != nil || res.Deduped {
		return res, err
	}
	s.notifyWebhooks(ctx, token, data)
	return res, nil
}

// notifyWebhooks is best effort: the wake went out, so a failure is logged, not answered.
func (s *Service) notifyWebhooks(ctx context.Context, token domain.WaitToken, data json.RawMessage) {
	if s.deps.Webhooks == nil {
		return
	}
	err := s.deps.Webhooks.Notify(ctx, domain.WebhookEvent{
		ID: token.ID, NamespaceID: token.NamespaceID, Type: domain.TokenCompletedEvent, Data: data,
		SubjectID: token.ID, At: s.deps.Clock.Now(),
	})
	if err != nil && s.deps.Log != nil {
		s.deps.Log.Error("token completion webhook fan-out", "tokenId", token.ID, "err", err)
	}
}
