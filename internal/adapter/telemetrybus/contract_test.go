package telemetrybus_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/internal/adapter/telemetrybus"
)

func TestTelemetryContract(t *testing.T) {
	porttest.RunTelemetryContract(t, func(*testing.T) porttest.TelemetryBackend {
		return func(*testing.T) domain.TelemetryAdapter { return telemetrybus.New() }
	})
}
