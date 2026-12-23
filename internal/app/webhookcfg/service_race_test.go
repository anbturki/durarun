package webhookcfg_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
)

const raceNamespace = "ns-race"

// racingStore runs afterRead once an edit has read the endpoint, so another writer lands
// between that read and the edit's write, as a request racing the sweeper would.
type racingStore struct {
	*sqlstore.Store
	afterRead func()
}

func (r *racingStore) GetWebhookEndpoint(ctx context.Context, id string) (domain.WebhookEndpoint, error) {
	e, err := r.Store.GetWebhookEndpoint(ctx, id)
	r.afterRead()
	return e, err
}

func newRaceEndpoint(t *testing.T) (*racingStore, *webhookcfg.Service, string) {
	t.Helper()
	store := &racingStore{Store: testpg.Open(t, fake.NewClock(serviceNow)), afterRead: func() {}}
	svc := newService(t, store)
	e, _, err := svc.CreateEndpoint(context.Background(), raceNamespace, webhookcfg.EndpointInput{
		URL: "https://hooks.example.com/race", EventTypes: []domain.WebhookEventType{domain.RunFailedEvent},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return store, svc, e.ID
}

func TestAnEditRacingTheSweeperKeepsTheDisableAndTheFailingStreak(t *testing.T) {
	ctx := context.Background()
	store, svc, id := newRaceEndpoint(t)
	failedAt := serviceNow.Add(-time.Hour)
	var once sync.Once
	store.afterRead = func() {
		once.Do(func() {
			if _, err := store.RecordWebhookEndpointOutcome(ctx, id, false, failedAt); err != nil {
				t.Errorf("outcome: %v", err)
			}
			if err := store.DisableWebhookEndpoint(ctx, id, domain.WebhookDisabledGone, serviceNow); err != nil {
				t.Errorf("disable: %v", err)
			}
		})
	}
	renamed := "renamed"
	if _, _, err := svc.UpdateEndpoint(ctx, raceNamespace, id, webhookcfg.EndpointPatch{Name: &renamed}); err != nil {
		t.Fatalf("update: %v", err)
	}
	got, err := store.Store.GetWebhookEndpoint(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != renamed || got.Enabled || got.DisabledReason != domain.WebhookDisabledGone {
		t.Fatalf("after the edit = name %q enabled %v reason %q, want renamed, off, gone", got.Name, got.Enabled, got.DisabledReason)
	}
	if got.FailingSince == nil || !got.FailingSince.Equal(failedAt) {
		t.Fatalf("failing since = %v, want %v kept", got.FailingSince, failedAt)
	}
}

func TestTwoRacingRotationsLeaveBothIssuedSecretsSigning(t *testing.T) {
	ctx := context.Background()
	store, svc, id := newRaceEndpoint(t)
	var read sync.WaitGroup
	read.Add(2)
	store.afterRead = func() {
		read.Done()
		read.Wait()
	}
	issued := make([]string, 2)
	var done sync.WaitGroup
	for i := range issued {
		done.Go(func() {
			_, secret, err := svc.UpdateEndpoint(ctx, raceNamespace, id, webhookcfg.EndpointPatch{RotateSecret: true})
			if err != nil {
				t.Errorf("rotate %d: %v", i, err)
			}
			issued[i] = secret
		})
	}
	done.Wait()
	got, err := store.Store.GetWebhookEndpoint(ctx, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	signing := []string{open(t, got.SecretEnc), open(t, got.PreviousSecretEnc)}
	slices.Sort(signing)
	slices.Sort(issued)
	if !slices.Equal(signing, issued) {
		t.Fatal("a rotation's secret was dropped: the endpoint does not sign with both issued secrets")
	}
}
