package telemetrybus_test

import (
	"testing"

	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/enginetest/porttest"
	"github.com/duraton/durarun/internal/adapter/telemetrybus"
)

func TestTelemetryContract(t *testing.T) {
	porttest.RunTelemetryContract(t, func(*testing.T) porttest.TelemetryBackend {
		return func(*testing.T) domain.TelemetryAdapter { return telemetrybus.New() }
	})
}
