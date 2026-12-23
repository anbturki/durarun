package sqlstore_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func createWaitToken(t *testing.T, store *sqlstore.Store, id string, runID *string) domain.WaitToken {
	t.Helper()
	token, err := store.CreateWaitToken(context.Background(), domain.WaitToken{
		ID: id, NamespaceID: domain.DefaultNamespaceID, SecretHash: sha256.Sum256([]byte("secret-" + id)),
		ExpiresAt: time.Unix(0, 0).Add(time.Hour), RunID: runID,
	})
	if err != nil {
		t.Fatalf("create token %s: %v", id, err)
	}
	return token
}

func expectRunID(t *testing.T, what string, got *string, want *string) {
	t.Helper()
	switch {
	case want == nil && got != nil:
		t.Fatalf("%s runId = %q, want none", what, *got)
	case want != nil && (got == nil || *got != *want):
		t.Fatalf("%s runId = %v, want %q", what, got, *want)
	}
}

func TestWaitTokenKeepsItsRun(t *testing.T) {
	withStore(t, func(t *testing.T, store *sqlstore.Store) {
		ctx := context.Background()
		mustCreateRun(t, store, "run-1")
		runID := "run-1"
		linked := createWaitToken(t, store, "wtk_linked", &runID)
		unlinked := createWaitToken(t, store, "wtk_unlinked", nil)
		expectRunID(t, "created", linked.RunID, &runID)
		expectRunID(t, "created unlinked", unlinked.RunID, nil)

		got, err := store.GetWaitToken(ctx, domain.DefaultNamespaceID, linked.ID)
		if err != nil {
			t.Fatalf("get token: %v", err)
		}
		expectRunID(t, "get", got.RunID, &runID)

		bySecret, err := store.WaitTokenBySecret(ctx, linked.SecretHash)
		if err != nil {
			t.Fatalf("token by secret: %v", err)
		}
		expectRunID(t, "by secret", bySecret.RunID, &runID)

		listed, err := store.ListWaitTokens(ctx, domain.DefaultNamespaceID, "", nil, 10)
		if err != nil || len(listed) != 2 {
			t.Fatalf("list tokens = %d, %v; want 2", len(listed), err)
		}
		for _, token := range listed {
			want := &runID
			if token.ID == unlinked.ID {
				want = nil
			}
			expectRunID(t, "listed "+token.ID, token.RunID, want)
		}

		completed, err := store.CompleteWaitToken(ctx, domain.DefaultNamespaceID, linked.ID, nil, nil)
		if err != nil {
			t.Fatalf("complete token: %v", err)
		}
		expectRunID(t, "completed", completed.RunID, &runID)
	})
}

// steppingClock answers its times in turn, then the last one for good.
type steppingClock struct {
	mu    sync.Mutex
	times []time.Time
}

func (c *steppingClock) then(times ...time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.times = times
}

func (c *steppingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.times[0]
	if len(c.times) > 1 {
		c.times = c.times[1:]
	}
	return now
}

// A token whose deadline passes between the expiry sweep and the completion is not
// completed: the completion checks the deadline itself.
func TestATokenPastItsDeadlineAtCompletionIsNotCompleted(t *testing.T) {
	created := time.Unix(0, 0)
	clk := &steppingClock{times: []time.Time{created}}
	store := openPG(t, clk)
	token := createWaitToken(t, store, "wtk_late", nil)
	clk.then(created, created.Add(2*time.Hour))
	ctx := context.Background()
	if _, err := store.CompleteWaitToken(ctx, domain.DefaultNamespaceID, token.ID, nil, nil); !errors.Is(err, domain.ErrTokenNotWaiting) {
		t.Fatalf("complete past the deadline err = %v, want %v", err, domain.ErrTokenNotWaiting)
	}
	if got, _ := store.GetWaitToken(ctx, domain.DefaultNamespaceID, token.ID); got.Status == domain.TokenCompleted {
		t.Fatalf("token = %+v, want it not completed", got)
	}
}
