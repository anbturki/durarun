package cronparse_test

import (
	"errors"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
)

func TestCheckScheduleInterval(t *testing.T) {
	now := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		expr    string
		minimum time.Duration
		refused bool
	}{
		{"every 59s under 60s", "@every 59s", time.Minute, true},
		{"every 1s", "TZ=UTC @every 1s", time.Minute, true},
		{"every 500ms rounds up to 1s", "@every 500ms", time.Minute, true},
		{"every 60s at 60s", "@every 60s", time.Minute, false},
		{"every minute", "* * * * *", time.Minute, false},
		{"every 5 minutes", "*/5 * * * *", time.Minute, false},
		{"an uneven list has a one minute gap", "0,1,30 * * * *", 2 * time.Minute, true},
		{"an uneven list at its smallest gap", "0,1,30 * * * *", time.Minute, false},
		{"the same daily time in UTC", "TZ=UTC 30 2 * * *", 24 * time.Hour, false},
		{"every 5 minutes at 5 minutes", "*/5 * * * *", 5 * time.Minute, false},
		{"every 5 minutes under 6 minutes", "*/5 * * * *", 6 * time.Minute, true},
		{"yearly", "0 0 1 1 *", 24 * time.Hour, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := domain.CheckScheduleInterval(cronparse.New(), tc.expr, tc.minimum, now)
			var tooShort *domain.ScheduleIntervalError
			if got := errors.As(err, &tooShort); got != tc.refused {
				t.Fatalf("refused = %v (%v), want %v", got, err, tc.refused)
			}
			if tc.refused && tooShort.Minimum != tc.minimum {
				t.Fatalf("minimum = %s, want %s", tooShort.Minimum, tc.minimum)
			}
		})
	}
}
