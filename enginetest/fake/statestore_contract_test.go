package fake_test

import (
	"testing"

	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/enginetest/fake"
	"github.com/duraton/durarun/enginetest/storetest"
)

func TestStateStoreContract(t *testing.T) {
	storetest.RunStateStoreContract(t, func(_ *testing.T, clk domain.Clock, opts storetest.Options) storetest.Store {
		return fake.NewStateStore(clk, domain.NoReservedApps{}, fake.WithNamespaces(opts.Namespaces...), fake.WithRedactKeys(opts.RedactKeys))
	})
}
