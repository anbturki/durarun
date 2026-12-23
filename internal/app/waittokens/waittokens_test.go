package waittokens_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/eventbus"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/internal/app/waittokens"
)

// wakeOnceFailing fails the first wake, as a store blip or a hung-up caller between the
// token's completion and its wake event looks from ingest.
type wakeOnceFailing struct {
	*sqlstore.Store
	failed bool
}

func (s *wakeOnceFailing) WakeEventWaiters(ctx context.Context, namespaceID, name string, data []byte, match domain.EventMatchFunc) ([]string, error) {
	if !s.failed {
		s.failed = true
		return nil, errors.New("the store is unavailable")
	}
	return s.Store.WakeEventWaiters(ctx, namespaceID, name, data, match)
}

type noopQueue struct{}

func (noopQueue) Enqueue(string, string, time.Time) {}
func (noopQueue) Ready() <-chan domain.ReadyRun     { return nil }
func (noopQueue) Stop()                             {}

type world struct {
	store   *sqlstore.Store
	service *waittokens.Service
	clock   *fake.Clock
	webhook *capturedWebhooks
}

type capturedWebhooks struct{ sent []domain.WebhookEvent }

func (c *capturedWebhooks) Notify(_ context.Context, ev domain.WebhookEvent) error {
	c.sent = append(c.sent, ev)
	return nil
}

func newWorld(t *testing.T) world {
	t.Helper()
	clk := fake.NewClock(time.Now())
	store := testpg.Open(t, clk)
	filter, err := celfilter.New()
	if err != nil {
		t.Fatalf("cel filter: %v", err)
	}
	ing := ingest.New(ingest.Deps{Reserved: domain.NoReservedApps{},
		Store: &wakeOnceFailing{Store: store}, Queue: noopQueue{}, Limiter: inproclimiter.New(clk),
		Filter: filter, Publisher: eventbus.New(), IDGen: idgen.New(), Clock: clk,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	webhooks := &capturedWebhooks{}
	return world{store: store, clock: clk, webhook: webhooks, service: waittokens.New(waittokens.Deps{Store: store, Ingestor: ing, Webhooks: webhooks, Clock: clk})}
}

func (w world) createToken(t *testing.T, secret string) domain.WaitToken {
	t.Helper()
	token, err := w.store.CreateWaitToken(context.Background(), domain.WaitToken{
		ID: "wtk_" + secret, NamespaceID: domain.DefaultNamespaceID, SecretHash: sha256.Sum256([]byte(secret)),
		ExpiresAt: w.clock.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	return token
}

func (w world) wakeEvents(t *testing.T) []domain.EventRecord {
	t.Helper()
	events, err := w.store.ListEvents(context.Background(), domain.ListEventsOptions{
		NamespaceID: domain.DefaultNamespaceID, Name: domain.TokenCompletedEvent, Limit: 10,
	})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	return events
}

func TestAWakeLostAfterCompletionIsSentByTheRetry(t *testing.T) {
	ctx := context.Background()
	refs := map[string]func(domain.WaitToken, [32]byte) waittokens.Ref{
		"by id": func(token domain.WaitToken, _ [32]byte) waittokens.Ref {
			return waittokens.Ref{NamespaceID: token.NamespaceID, ID: token.ID}
		},
		"by secret": func(_ domain.WaitToken, hash [32]byte) waittokens.Ref {
			return waittokens.Ref{SecretHash: &hash}
		},
	}
	for name, refOf := range refs {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			token := w.createToken(t, "secret-1")
			ref := refOf(token, sha256.Sum256([]byte("secret-1")))

			if _, err := w.service.Complete(ctx, ref, json.RawMessage(`{"approved":true}`)); err == nil {
				t.Fatal("the first completion was expected to fail on its wake")
			}
			retried, err := w.service.Complete(ctx, ref, json.RawMessage(`{"approved":false}`))
			if err != nil {
				t.Fatalf("retry = %v, want the wake sent and the token answered", err)
			}
			if retried.Status != domain.TokenCompleted || !approved(t, retried.Data) {
				t.Fatalf("retry answered %s %s, want the first completion's token", retried.Status, retried.Data)
			}
			events := w.wakeEvents(t)
			if len(events) != 1 {
				t.Fatalf("wake events = %d, want exactly 1", len(events))
			}
			var data struct {
				TokenID string `json:"tokenId"`
				Outcome string `json:"outcome"`
			}
			if err := json.Unmarshal(events[0].Data, &data); err != nil || data.TokenID != token.ID || data.Outcome != string(domain.TokenWaitCompleted) {
				t.Fatalf("wake event data = %s, want token %s completed", events[0].Data, token.ID)
			}

			if _, err := w.service.Complete(ctx, ref, nil); !errors.Is(err, domain.ErrTokenNotWaiting) {
				t.Fatalf("third completion = %v, want token_not_waiting once the wake went out", err)
			}
			if events := w.wakeEvents(t); len(events) != 1 {
				t.Fatalf("wake events after a third completion = %d, want still 1", len(events))
			}
		})
	}
}

func approved(t *testing.T, data json.RawMessage) bool {
	t.Helper()
	var decision struct {
		Approved bool `json:"approved"`
	}
	if err := json.Unmarshal(data, &decision); err != nil {
		t.Fatalf("token data %s: %v", data, err)
	}
	return decision.Approved
}

func TestACompletionPastTheDedupeWindowIsNotResent(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t)
	token := w.createToken(t, "secret-2")
	ref := waittokens.Ref{NamespaceID: token.NamespaceID, ID: token.ID}
	if _, err := w.service.Complete(ctx, ref, nil); err == nil {
		t.Fatal("the first completion was expected to fail on its wake")
	}
	w.clock.Advance(domain.DefaultDedupeWindow)
	if _, err := w.service.Complete(ctx, ref, nil); !errors.Is(err, domain.ErrTokenNotWaiting) {
		t.Fatalf("completion past the window = %v, want token_not_waiting", err)
	}
	if events := w.wakeEvents(t); len(events) != 0 {
		t.Fatalf("wake events = %d, want none past the window", len(events))
	}
}

func TestAnUnknownTokenIsNotFound(t *testing.T) {
	w := newWorld(t)
	hash := sha256.Sum256([]byte("nobody"))
	if _, err := w.service.Complete(context.Background(), waittokens.Ref{SecretHash: &hash}, nil); !errors.Is(err, domain.ErrTokenNotFound) {
		t.Fatalf("complete = %v, want token_not_found", err)
	}
}

// workflows/token.completed reaches the endpoints subscribed to it once the wake went out,
// under the token id as its webhook-id.
func TestACompletedTokenIsSentToItsEndpoints(t *testing.T) {
	w := newWorld(t)
	token := w.createToken(t, "secret-hooks")
	ref := waittokens.Ref{NamespaceID: domain.DefaultNamespaceID, ID: token.ID}
	if _, err := w.service.Complete(context.Background(), ref, json.RawMessage(`{"approved":true}`)); err == nil {
		t.Fatal("the first wake was meant to fail")
	}
	if len(w.webhook.sent) != 0 {
		t.Fatalf("sent %+v before the wake went out", w.webhook.sent)
	}
	if _, err := w.service.Complete(context.Background(), ref, json.RawMessage(`{"approved":true}`)); err != nil {
		t.Fatalf("complete: %v", err)
	}
	if len(w.webhook.sent) != 1 {
		t.Fatalf("sent %+v, want one", w.webhook.sent)
	}
	ev := w.webhook.sent[0]
	var data struct {
		TokenID string `json:"tokenId"`
	}
	if err := json.Unmarshal(ev.Data, &data); err != nil || ev.ID != token.ID || ev.Type != domain.TokenCompletedEvent || ev.NamespaceID != domain.DefaultNamespaceID || data.TokenID != token.ID || ev.SubjectID != token.ID {
		t.Fatalf("event %+v (%v)", ev, err)
	}
}
