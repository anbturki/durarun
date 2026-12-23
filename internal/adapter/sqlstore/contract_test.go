package sqlstore_test

import (
	"testing"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/storetest"
	"github.com/anbturki/durarun/enginetest/testpg"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
)

func TestStateStoreContract(t *testing.T) {
	storetest.RunStateStoreContract(t, func(t *testing.T, clk domain.Clock, opts storetest.Options) storetest.Store {
		store := testpg.Open(t, clk, sqlstore.WithRedactKeys(opts.RedactKeys))
		testpg.SeedNamespaces(t, testpg.DSN(t), clk.Now(), opts.Namespaces...)
		return store
	})
}
