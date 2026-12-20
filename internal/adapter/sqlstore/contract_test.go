package sqlstore_test

import (
	"testing"

	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/enginetest/storetest"
	"github.com/duraton/durarun/enginetest/testpg"
	"github.com/duraton/durarun/internal/adapter/sqlstore"
)

func TestStateStoreContract(t *testing.T) {
	storetest.RunStateStoreContract(t, func(t *testing.T, clk domain.Clock, opts storetest.Options) storetest.Store {
		store := testpg.Open(t, clk, sqlstore.WithRedactKeys(opts.RedactKeys))
		testpg.SeedNamespaces(t, testpg.DSN(t), clk.Now(), opts.Namespaces...)
		return store
	})
}
