package redislimiter_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/internal/adapter/redislimiter"
)

const redisDB = 14

func TestLimiterContract(t *testing.T) {
	porttest.RunLimiterContract(t, func(t *testing.T) porttest.LimiterBackend {
		url := redistest.FreshRedis(t, redisDB)
		return func(t *testing.T, clk domain.Clock) domain.LimiterAdapter {
			l, err := redislimiter.New(url, clk)
			if err != nil {
				t.Fatalf("open redis limiter: %v", err)
			}
			t.Cleanup(func() { _ = l.Close() })
			return l
		}
	})
}
