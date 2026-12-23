package sqlstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
)

func TestRaisedByRoundTrips(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	for _, want := range domain.ApprovalRaisedByValues {
		t.Run(string(want), func(t *testing.T) {
			created, err := s.CreateApproval(ctx, domain.CreateApprovalInput{
				NamespaceID: domain.DefaultNamespaceID,
				ID:          "apr-" + string(want), RunID: "run-1", Tool: "issue-refund",
				RequestedAt: time.Now(), RaisedBy: want,
			})
			if err != nil {
				t.Fatalf("create approval: %v", err)
			}
			if created.RaisedBy != want {
				t.Errorf("raisedBy = %q, want %q", created.RaisedBy, want)
			}
			read, err := s.GetApproval(ctx, created.ID)
			if err != nil {
				t.Fatalf("get approval: %v", err)
			}
			if read.RaisedBy != want {
				t.Errorf("raisedBy re-read = %q, want %q", read.RaisedBy, want)
			}
		})
	}
}

// The migration adds the column with no default, so a row nobody recorded an origin for
// reads back empty. That is the state every approval stored before this existed is in,
// and it has to survive the round trip as unknown: a reader that saw "request" here
// would label a historical gate hand-written on no evidence at all.
func TestAnUnrecordedOriginStaysUnknown(t *testing.T) {
	ctx := context.Background()
	s := apprStore(t)
	created, err := s.CreateApproval(ctx, domain.CreateApprovalInput{
		NamespaceID: domain.DefaultNamespaceID,
		ID:          "apr-1", RunID: "run-1", Tool: "issue-refund", RequestedAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("create approval: %v", err)
	}
	if created.RaisedBy != "" {
		t.Errorf("raisedBy = %q, want empty so a reader renders nothing", created.RaisedBy)
	}
	listed, err := s.ListApprovals(ctx, domain.ListApprovalsOptions{NamespaceID: domain.DefaultNamespaceID, RunID: "run-1"})
	if err != nil || len(listed) != 1 {
		t.Fatalf("ListApprovals = (%v, %v), want the one row", listed, err)
	}
	if listed[0].RaisedBy != "" {
		t.Errorf("raisedBy in the inbox listing = %q, want empty", listed[0].RaisedBy)
	}
}
