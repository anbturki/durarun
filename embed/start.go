package embed

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	// The cron previews and schedules read IANA zones; the image may carry none.
	_ "time/tzdata"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/adapter/celfilter"
	"github.com/anbturki/durarun/internal/adapter/clock"
	"github.com/anbturki/durarun/internal/adapter/httpserver"
	"github.com/anbturki/durarun/internal/adapter/sqlstore"
	"github.com/anbturki/durarun/internal/app/waittokens"
	"github.com/anbturki/durarun/internal/app/webhookcfg"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/internal/metrics"
	"github.com/anbturki/durarun/internal/problem"
)

type closer func()

type closers []closer

func (c *closers) add(f closer) { *c = append(*c, f) }

func (c closers) release() {
	for i := len(c) - 1; i >= 0; i-- {
		c[i]()
	}
}

type adapters struct {
	clock     domain.Clock
	recorder  *metrics.Recorder
	telemetry domain.TelemetryAdapter
	engine    *sqlstore.Store
	stores    Stores
	queue     domain.QueueAdapter
	limiter   domain.LimiterAdapter
	cipher    *Cipher
	egress    egress.Policy
	filter    *celfilter.Filter
	probes    []httpserver.Probe
}

// Start builds the engine and starts its loops; Close on the result stops them.
func Start(ctx context.Context, o Options) (_ *Engine, err error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	var opened closers
	defer func() {
		if err != nil {
			opened.release()
		}
	}()
	a, err := openAdapters(ctx, o, &opened)
	if err != nil {
		return nil, err
	}
	svc, err := buildServices(o, a)
	if err != nil {
		return nil, err
	}
	if lossy, ok := a.queue.(domain.QueueResyncer); ok {
		lossy.SetResync(svc.scheduler.Recover)
	}
	built := builtOf(ctx, o, a, svc)
	stop, err := spawnLoops(ctx, o, built, svc)
	if err != nil {
		return nil, err
	}
	opened.add(stop)
	return &Engine{
		Internal: internalHandler(o, built),
		Connect:  svc.gateway.Listener(o.Admission, connectReadiness(ctx, a.probes, o.Log)),
		Close:    opened.release,
	}, nil
}

// UseProblemCodes makes file the codes every problem body in the process is written from:
// the engine's codes and those an embedder's own routes and errors write.
func UseProblemCodes(file []byte) error { return problem.Use(file) }

func connectReadiness(ctx context.Context, probes []httpserver.Probe, log *slog.Logger) http.Handler {
	return httpserver.PublicReadiness(ctx, httpserver.ProbeReadiness(probes, log, httpserver.PublicReadinessTTL, time.Now))
}

func openAdapters(ctx context.Context, o Options, opened *closers) (adapters, error) {
	recorder, err := metrics.NewRecorder()
	if err != nil {
		return adapters{}, err
	}
	a := adapters{clock: clock.New(), recorder: recorder}
	if a.telemetry, err = openTelemetry(o.Settings, o.Log); err != nil {
		return adapters{}, err
	}
	opened.add(func() { _ = a.telemetry.Close() })
	telemetry := sqlstore.WithTelemetry(a.telemetry)
	if a.engine, err = openStore(ctx, o, a.clock, telemetry); err != nil {
		return adapters{}, err
	}
	opened.add(func() { _ = a.engine.Close() })
	if a.cipher, err = openSecretCipher(o.Settings); err != nil {
		return adapters{}, err
	}
	if a.stores, err = openStores(o, a, storeOptions(o, telemetry)); err != nil {
		return adapters{}, err
	}
	opened.add(a.stores.Close)
	if err := openRest(o, &a, opened); err != nil {
		return adapters{}, err
	}
	return a, nil
}

func openStores(o Options, a adapters, storeOpts []sqlstore.Option) (Stores, error) {
	if o.Stores == nil {
		return Stores{State: a.engine, NewWork: a.engine, Close: func() {}}, nil
	}
	stores, err := o.Stores(Base{Engine: a.engine, Clock: a.clock, Log: o.Log, Cipher: a.cipher, StoreOptions: storeOpts})
	if err != nil {
		return Stores{}, err
	}
	if stores.NewWork == nil {
		stores.NewWork = stores.State
	}
	if stores.Close == nil {
		stores.Close = func() {}
	}
	return stores, nil
}

func openRest(o Options, a *adapters, opened *closers) error {
	queue, queueProbes, err := openQueue(o.Settings, a.clock, o.Log)
	if err != nil {
		return err
	}
	a.queue = queue
	opened.add(queue.Stop)
	limiter, limiterProbes, err := openLimiter(o.Settings, a.clock)
	if err != nil {
		return err
	}
	a.limiter = limiter
	opened.add(func() { _ = limiter.Close() })
	a.probes = readinessProbes([]httpserver.Probe{{Name: storeProbeName, Check: a.engine.Ping}}, queueProbes, limiterProbes)
	if a.egress, err = egress.NewPolicy(o.Settings.Webhooks.AllowCIDRs); err != nil {
		return err
	}
	a.filter, err = celfilter.New()
	return err
}

func builtOf(ctx context.Context, o Options, a adapters, svc services) Built {
	store := a.stores.State
	tokens := waittokens.New(waittokens.Deps{Store: store, Ingestor: svc.ingestor, Webhooks: svc.webhooks, Clock: a.clock, Log: o.Log})
	var routed Tokens = tokens
	if o.WrapTokens != nil {
		routed = o.WrapTokens(tokens)
	}
	var webhookConfig httpserver.WebhookConfigurer
	if a.cipher != nil {
		webhookConfig = webhookcfg.New(store, a.cipher, svc.ids, a.clock, o.Log, webhookcfg.Settings{
			RotationOverlap: o.Settings.Webhooks.RotationOverlap,
			URLs:            webhookURLPolicy(o.Settings.Webhooks),
			MaxAttempts:     webhookRetryPolicy(o.Settings.Webhooks).MaxAttempts(),
		})
	}
	server := httpserver.Deps{
		Reserved: o.Reserved, RunnerKinds: svc.runnerKinds, Ingestor: svc.ingestor, Controller: svc.controller,
		Reader: store, Namespaces: store, Connections: svc.gateway, Counts: store, Cron: svc.cron,
		Schedules: svc.schedules, ScheduleStore: store, WaitTokens: store, TokenIssuer: routed, TokenCompleter: routed,
		IDs: svc.ids, Callers: o.Callers, WebhookConfig: webhookConfig, WebhookEvents: svc.webhooks, Log: o.Log,
		BaseCtx: ctx, StreamPoll: time.Duration(o.Settings.StreamPollMs) * time.Millisecond,
		TransitionMaxLookback: o.Settings.TransitionMaxLookback, Telemetry: a.telemetry, Probes: a.probes,
		MetricsGatherer: o.MetricsGatherer,
	}
	return Built{
		Settings: o.Settings, Clock: a.clock, Log: o.Log, Store: store, Queue: a.queue,
		Registrar: svc.registrar, Schedules: svc.schedules, WaitTokens: tokens, Server: server,
		Sweeps: svc.loops.sweeps(o.Settings, svc.schedules), Recover: svc.scheduler.Recover,
	}
}

func internalHandler(o Options, built Built) http.Handler {
	deps := built.Server
	if o.Routes != nil {
		routes := o.Routes(built)
		deps.NamespaceRoutes, deps.UnscopedRoutes = routes.Namespace, routes.Unscoped
	}
	return httpserver.Handler(deps)
}
