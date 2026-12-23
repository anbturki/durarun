package inproclimiter_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/internal/adapter/inproclimiter"
)

func TestLimiterContract(t *testing.T) {
	porttest.RunLimiterContract(t, func(*testing.T) porttest.LimiterBackend {
		return func(_ *testing.T, clk domain.Clock) domain.LimiterAdapter {
			return inproclimiter.New(clk)
		}
	})
}
