// Package runevents sends the workflows/run.* events at a run's terminal transition.
package runevents

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Subscribers reports whether a namespace has a workflow an event name triggers.
type Subscribers interface {
	HasEventSubscribers(ctx context.Context, namespaceID, eventName string) (bool, error)
}

// Emitter ingests an engine event at a causal depth: *ingest.Ingestor.
type Emitter interface {
	Emit(ctx context.Context, namespaceID string, req protocol.EventRequest, depth int) error
}

// Publisher sends a run's outcome event and workflows/run.finished, each only when a
// workflow of the namespace subscribes to it, so an unused event writes nothing.
// Best effort after the terminal commit, like the metric and the webhook: a crash between
// the two loses the event.
type Publisher struct {
	subscribers Subscribers
	emitter     Emitter
	log         *slog.Logger
}

func New(subscribers Subscribers, emitter Emitter, log *slog.Logger) *Publisher {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Publisher{subscribers: subscribers, emitter: emitter, log: log}
}

// Finished sends the events of run reaching status. Nothing is sent for a shadow run, a
// run at the depth cap, or a run a run event started (the loop guard: a watcher of every
// finish never feeds on its own). Each event carries the run's depth plus one.
func (p *Publisher) Finished(ctx context.Context, run domain.Run, status domain.RunStatus, failureCode string) {
	if p == nil || p.emitter == nil || run.Shadowed() || run.Depth >= domain.MaxInvokeDepth || domain.IsRunEvent(run.EventName) {
		return
	}
	outcome, ok := domain.RunEventFor(status)
	if !ok {
		return
	}
	data, err := json.Marshal(domain.RunEventData{
		RunID: run.ID, Workflow: run.WorkflowName, App: run.App, Status: string(status), FailureCode: failureCode,
	})
	if err != nil {
		p.log.Error("run event marshal", "runId", run.ID, "err", err)
		return
	}
	for _, name := range []string{outcome, domain.RunFinishedEvent} {
		p.send(ctx, run, name, data)
	}
}

func (p *Publisher) send(ctx context.Context, run domain.Run, name string, data json.RawMessage) {
	has, err := p.subscribers.HasEventSubscribers(ctx, run.NamespaceID, name)
	if err != nil {
		p.log.Error("run event subscriber check", "runId", run.ID, "event", name, "err", err)
		return
	}
	if !has {
		return
	}
	if err := p.emitter.Emit(ctx, run.NamespaceID, protocol.EventRequest{Name: name, App: run.App, Data: data}, run.Depth+1); err != nil {
		p.log.Error("run event emit", "runId", run.ID, "event", name, "err", err)
	}
}
