package fake_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/fake"
	"github.com/anbturki/durarun/enginetest/storetest"
)

func TestStateStoreContract(t *testing.T) {
	storetest.RunStateStoreContract(t, func(_ *testing.T, clk domain.Clock, opts storetest.Options) storetest.Store {
		return fake.NewStateStore(clk, domain.NoReservedApps{}, fake.WithNamespaces(opts.Namespaces...), fake.WithRedactKeys(opts.RedactKeys))
	})
}
