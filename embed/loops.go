package embed

import (
	"context"
	"log/slog"
	"time"

	"github.com/anbturki/durarun/internal/app/batch"
	"github.com/anbturki/durarun/internal/app/cron"
	"github.com/anbturki/durarun/internal/app/debounce"
	"github.com/anbturki/durarun/internal/app/dedupe"
	"github.com/anbturki/durarun/internal/app/reaper"
	"github.com/anbturki/durarun/internal/app/retention"
	"github.com/anbturki/durarun/internal/app/schedules"
	"github.com/anbturki/durarun/internal/app/statebytes"
	"github.com/anbturki/durarun/internal/app/webhookdelivery"
)

type loops struct {
	debounce   *debounce.Sweeper
	batch      *batch.Sweeper
	cron       *cron.Sweeper
	dedupe     *dedupe.Sweeper
	webhooks   *webhookdelivery.Sweeper
	stateBytes *statebytes.Sampler
	reaper     *reaper.Reaper
	retention  *retention.Sweeper
}

func newLoops(o Options, a adapters, svc services) loops {
	settings, log, store, newWork, clk, queue := o.Settings, o.Log, a.stores.State, a.stores.NewWork, a.clock, a.queue
	return loops{
		debounce: debounce.New(debounce.Deps{Store: newWork, Queue: queue, IDGen: svc.ids, Clock: clk, Log: log}),
		batch:    batch.New(batch.Deps{Store: newWork, Queue: queue, IDGen: svc.ids, Clock: clk, Log: log}),
		cron:     cron.New(cron.Deps{Store: store, Runners: store, Cron: svc.cron, Namespaces: store, Dispatcher: svc.ingestor, Clock: clk, Log: log}),
		dedupe:   dedupe.New(dedupe.Deps{Store: store, Clock: clk, Log: log}),
		webhooks: webhookdelivery.New(webhookdelivery.Deps{
			Store: store, Events: webhookdelivery.NewPublisher(svc.webhooks, store, svc.ingestor, log),
			Clock: clk, IDGen: svc.ids, Cipher: a.cipher,
			Client:              newGuardedClient(a.egress, settings.Webhooks.Timeout),
			Signers:             standardWebhooksSigners{},
			Retry:               webhookRetryPolicy(settings.Webhooks),
			Health:              webhookdelivery.Health{AutoDisable: settings.Webhooks.AutoDisable, DisableAfter: settings.Webhooks.DisableAfterFailing},
			Throttle:            webhookThrottlePolicy(settings.Webhooks),
			Log:                 log,
			Owner:               settings.EngineID,
			Workers:             settings.Webhooks.Workers,
			EndpointConcurrency: settings.Webhooks.EndpointConcurrency,
			Interval:            settings.Webhooks.SweepInterval,
			LeaseMs:             settings.LeaseMs,
		}),
		stateBytes: statebytes.New(statebytes.Deps{Store: store, Clock: clk, Log: log, Interval: settings.StateBytesSampleInterval}),
		reaper:     reaper.New(reaper.Deps{Store: store, Queue: queue, Clock: clk, Log: log, Interval: settings.ReaperSweepInterval, Grace: time.Duration(settings.LeaseMs) * time.Millisecond}),
		retention: retention.New(retention.Deps{
			Store: store, Namespaces: store, Usage: store, Clock: clk, Log: log, MaxAge: settings.RetentionMaxAge(), Interval: settings.RetentionSweepInterval,
		}),
	}
}

func (l loops) sweeps(settings Config, s *schedules.Service) Sweeps {
	return Sweeps{
		LeaseExpiry:     Sweep{Pass: l.reaper.Sweep, Floor: settings.ReaperSweepInterval},
		Cron:            Sweep{Pass: l.cron.Sweep, Floor: cron.DefaultInterval},
		Schedule:        Sweep{Pass: s.Sweep, Floor: schedules.DefaultInterval},
		Debounce:        Sweep{Pass: l.debounce.Sweep, Floor: debounce.DefaultInterval},
		Batch:           Sweep{Pass: l.batch.Sweep, Floor: batch.DefaultInterval},
		WebhookDelivery: Sweep{Pass: l.webhooks.Sweep, Floor: settings.Webhooks.SweepInterval},
		Dedupe:          Sweep{Pass: l.dedupe.Sweep, Floor: dedupe.DefaultInterval},
		Retention:       Sweep{Pass: l.retention.Sweep, Every: settings.RetentionSweepInterval},
		StateBytes:      Sweep{Pass: l.stateBytes.Sample, Every: settings.StateBytesSampleInterval},
	}
}

func spawnLoops(ctx context.Context, o Options, built Built, svc services) (closer, error) {
	loopCtx, stopLoops := context.WithCancel(ctx)
	runs := []Loop{svc.scheduler}
	if o.Loops != nil {
		extra, err := o.Loops(ctx, built)
		if err != nil {
			stopLoops()
			return nil, err
		}
		runs = append(runs, extra...)
	}
	done := make([]<-chan struct{}, 0, len(runs)+1)
	for _, loop := range runs {
		done = append(done, spawn(loopCtx, loop))
	}
	return func() {
		stopLoops()
		waitLoops(append(done, settled(svc.loops.webhooks)), o.Settings.ShutdownTimeout, o.Log)
	}, nil
}

func spawn(ctx context.Context, loop Loop) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.Run(ctx)
	}()
	return done
}

func settled(webhooks *webhookdelivery.Sweeper) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		webhooks.Wait()
		close(done)
	}()
	return done
}

func waitLoops(loops []<-chan struct{}, timeout time.Duration, log *slog.Logger) {
	deadline := time.After(timeout)
	for _, done := range loops {
		select {
		case <-done:
		case <-deadline:
			log.Warn("background loop drain timed out; proceeding to close")
			return
		}
	}
}
