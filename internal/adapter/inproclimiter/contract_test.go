package inproclimiter_test

import (
	"testing"

	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/enginetest/porttest"
	"github.com/duraton/durarun/internal/adapter/inproclimiter"
)

func TestLimiterContract(t *testing.T) {
	porttest.RunLimiterContract(t, func(*testing.T) porttest.LimiterBackend {
		return func(_ *testing.T, clk domain.Clock) domain.LimiterAdapter {
			return inproclimiter.New(clk)
		}
	})
}
