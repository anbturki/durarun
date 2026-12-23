package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

// A put sets the pause when it is given; a replace without one keeps the stored pause and
// a create without one is live.
func TestPutScheduleSetsThePauseOnlyWhenGiven(t *testing.T) {
	withStoreClk(t, func(t *testing.T, store *sqlstore.Store, _ *fake.Clock) {
		ctx := context.Background()
		if _, err := store.EnsureNamespace(ctx, domain.NamespaceSpec{ID: otherNamespace}); err != nil {
			t.Fatalf("ensure namespace: %v", err)
		}
		sch := domain.WorkflowSchedule{
			NamespaceID: otherNamespace, App: "demo", Workflow: "wf", Cron: "0 9 * * *", Timezone: "UTC",
			Overlap: domain.ScheduleOverlapAllowAll, MissedFire: domain.MissedFireOnce, CatchUpWindow: time.Hour,
			NextFireAt: time.Now().Add(time.Hour),
		}
		on, off := true, false
		steps := []struct {
			name   string
			id     string
			paused *bool
			want   bool
		}{
			{"create without a pause", "wfs_live", nil, false},
			{"create paused", "wfs_paused", &on, true},
			{"replace without a pause", "wfs_paused", nil, true},
			{"replace unpaused", "wfs_paused", &off, false},
			{"replace without a pause again", "wfs_paused", nil, false},
			{"replace paused", "wfs_live", &on, true},
		}
		for _, step := range steps {
			sch.ID = step.id
			got, _, err := store.PutSchedule(ctx, sch, step.paused, 0)
			if err != nil {
				t.Fatalf("%s: %v", step.name, err)
			}
			if got.Paused != step.want {
				t.Fatalf("%s: paused = %v, want %v", step.name, got.Paused, step.want)
			}
		}
	})
}
