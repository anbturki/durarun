package embed

import (
	"github.com/duraton/durarun/domain"
	"github.com/duraton/durarun/internal/adapter/connectgw"
	"github.com/duraton/durarun/internal/adapter/httpserver"
	"github.com/duraton/durarun/internal/app/orchestrator"
	"github.com/duraton/durarun/internal/app/retention"
	"github.com/duraton/durarun/internal/app/schedules"
	"github.com/duraton/durarun/internal/app/statebytes"
	"github.com/duraton/durarun/internal/app/waittokens"
	"github.com/duraton/durarun/internal/app/webhookcfg"
)

// Store is the state the engine runs on: every namespace's runs, runners, schedules and tokens.
type Store interface {
	domain.StateStore
	domain.NamespaceReader
	domain.RunnerRegistry
	connectgw.ChunkAppender
	connectgw.RunnerStore
	httpserver.NamespaceCounts
	httpserver.Namespaces
	httpserver.Reader
	httpserver.ScheduleStore
	httpserver.WaitTokens
	orchestrator.NamespaceLimits
	orchestrator.RunExpiries
	retention.UsageStore
	schedules.Store
	statebytes.Store
	waittokens.Store
	webhookcfg.Store
}

var _ Store = (*EngineStore)(nil)
