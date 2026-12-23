package embed

import (
	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/connectgw"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/app/retention"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/statebytes"
	"github.com/anbturki/durarun/internal/app/waittokens"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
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
