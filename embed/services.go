package embed

import (
	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/connectgw"
	"github.com/anbturki/durarun/internal/adapter/cronparse"
	"github.com/anbturki/durarun/internal/adapter/eventbus"
	"github.com/anbturki/durarun/internal/adapter/idgen"
	"github.com/anbturki/durarun/internal/adapter/invokekeys"
	"github.com/anbturki/durarun/internal/adapter/runnerclient"
	"github.com/anbturki/durarun/internal/adapter/runnertransports"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/internal/app/control"
	"github.com/anbturki/durarun/internal/app/ingest"
	"github.com/anbturki/durarun/internal/app/orchestrator"
	"github.com/anbturki/durarun/internal/app/registry"
	"github.com/anbturki/durarun/internal/app/runevents"
	"github.com/anbturki/durarun/internal/app/scheduler"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/webhookdelivery"
	"github.com/anbturki/durarun/internal/egress"
)

type services struct {
	ids         domain.IDGen
	cron        cronparse.Parser
	webhooks    *webhookdelivery.Notifier
	ingestor    *ingest.Ingestor
	registrar   *registry.Registrar
	gateway     *connectgw.Hub
	controller  *control.Controller
	scheduler   *scheduler.Scheduler
	schedules   *schedules.Service
	runnerKinds domain.RunnerKinds
	loops       loops
}

func buildServices(o Options, a adapters) (services, error) {
	settings, log, store, clk := o.Settings, o.Log, a.stores.State, a.clock
	svc := services{ids: idgen.New(), cron: cronparse.New()}
	svc.webhooks = webhookdelivery.NewNotifier(store, clk, log, webhookdelivery.NotifierSettings{
		MaxAttempts: webhookRetryPolicy(settings.Webhooks).MaxAttempts(), MaxPayloadBytes: settings.Webhooks.MaxPayloadBytes,
		URLs: webhookURLPolicy(settings.Webhooks),
	})
	svc.ingestor = ingest.New(ingest.Deps{Store: a.stores.NewWork, Queue: a.queue, Limiter: a.limiter, Filter: a.filter, Publisher: eventbus.New(), IDGen: svc.ids, Clock: clk, Log: log, Metrics: a.recorder, EventLookback: settings.EventLookback, Reserved: o.Reserved})
	svc.registrar = registry.New(registry.Deps{Store: store, Runners: store, Filter: a.filter, Cron: svc.cron, Namespaces: store, Clock: clk, Reserved: o.Reserved, ModelRefs: o.ModelRefs})
	svc.gateway = connectgw.New(connectgw.Deps{
		Registrar: svc.registrar, Store: store, Chunks: store, IDGen: svc.ids, Log: log,
		InvokeTimeout: settings.InvokeTimeout, RevokedKeyTTL: settings.RevokedKeyTTL,
	})
	keys := invokekeys.NewDerived(o.InvokeKeyPrefix, []byte(settings.SigningSecret), []byte(settings.SigningSecretFallback))
	serveRunners := runnerclient.New(settings.InvokeTimeout, signing.NewInvokeSigner(), keys, egress.NewInfrastructurePolicy())
	routed := append([]runnertransports.Routed{{Prefix: domain.RunnerConnScheme, Transport: svc.gateway.Transport()}}, o.Runners...)
	transports, err := runnertransports.New(serveRunners.Transport(), routed...)
	if err != nil {
		return services{}, err
	}
	svc.runnerKinds = transports
	orch := orchestrator.New(orchestrator.Deps{
		Store: store, Registry: store, Runner: transports, Clock: clk, Dispatcher: svc.ingestor,
		Webhooks: svc.webhooks, Log: log, Metrics: a.recorder, Limiter: a.limiter,
		SampleRatio: settings.OTelSampleRatio, Namespaces: store, Expiries: store,
		NoRunnerRetryDelay: settings.NoRunnerRetryDelay, NoRunnerMaxWait: settings.NoRunnerMaxWait,
		Reserved: o.Reserved,
	})
	svc.controller = control.New(control.Deps{Store: store, Queue: a.queue, IDGen: svc.ids, Clock: clk,
		Webhooks: svc.webhooks, Log: log, Dispatcher: svc.ingestor, Runners: store,
		RunEvents: runevents.New(store, svc.ingestor, log), Reserved: o.Reserved})
	if err := a.recorder.ObserveQueueDepth(a.queue.Depth); err != nil {
		return services{}, err
	}
	svc.scheduler = scheduler.New(scheduler.Deps{
		Orchestrator: orch, Queue: a.queue, Store: store, Clock: clk, Log: log, EngineID: settings.EngineID,
		Workers: settings.SchedulerWorkerCount(), NamespaceShare: settings.SchedulerNamespaceShare,
		LeaseMs: settings.LeaseMs, LeaseRenewInterval: settings.LeaseRenewInterval(),
	})
	svc.schedules = schedules.New(schedules.Deps{
		Store: store, Starter: svc.controller, Cron: svc.cron, Namespaces: store, Clock: clk, Log: log,
		StartGrace: settings.ScheduleStartGrace, Reserved: o.Reserved,
	})
	svc.loops = newLoops(o, a, svc)
	return svc, nil
}
