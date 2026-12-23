package runnerclient_test

import (
	"context"

	"github.com/anbturki/durarun/domain"
)

// stubResolver returns fixed keys, standing in for the per-namespace resolver.
type stubResolver struct{ keys domain.InvokeKeys }

func (s stubResolver) InvokeKeys(context.Context, string, string) (domain.InvokeKeys, error) {
	return s.keys, nil
}
