package embed

import (
	"github.com/anbturki/durarun/internal/adapter/connectgw"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/adapter/runnertransports"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/waittokens"
	"github.com/anbturki/durarun/internal/config"
	"github.com/anbturki/durarun/internal/secretbox"
)

type (
	Config       = config.Config
	Callers      = httpserver.Callers
	Caller       = httpserver.Caller
	Admission    = connectgw.Admission
	Route        = httpserver.Route
	ServerDeps   = httpserver.Deps
	Probe        = httpserver.Probe
	EngineStore  = sqlstore.Store
	StoreOption  = sqlstore.Option
	Cipher       = secretbox.Cipher
	RoutedRunner = runnertransports.Routed
	Registrar    = registry.Registrar
	Schedules    = schedules.Service
	WaitTokens   = waittokens.Service
)

// Tokens issues and completes wait tokens.
type Tokens interface {
	httpserver.TokenIssuer
	httpserver.TokenCompleter
}
