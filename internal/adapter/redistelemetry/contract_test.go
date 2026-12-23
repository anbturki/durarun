package redistelemetry_test

import (
	"io"
	"log/slog"
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/enginetest/porttest/redistest"
	"github.com/anbturki/durarun/internal/adapter/redistelemetry"
)

const redisDB = 13

func TestTelemetryContract(t *testing.T) {
	porttest.RunTelemetryContract(t, func(t *testing.T) porttest.TelemetryBackend {
		url := redistest.FreshRedis(t, redisDB)
		return func(t *testing.T) domain.TelemetryAdapter {
			b, err := redistelemetry.New(url, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatalf("open redis telemetry: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			return b
		}
	})
}
