package domain

import (
	"context"
	"slices"
)

// Adapter is what every full-port adapter carries beside its port methods: the optional
// features it supports, from its port's closed capability set, and a health check
// against the service it depends on (nil when it depends on none).
type Adapter[C ~string] interface {
	Capabilities() []C
	Health(ctx context.Context) error
}

// Supports reports whether a declares capability c.
func Supports[C ~string](a Adapter[C], c C) bool {
	return slices.Contains(a.Capabilities(), c)
}

type QueueKind string

const (
	QueueKindInProcess QueueKind = "in-process"
	QueueKindRedis     QueueKind = "redis"
)

var QueueKinds = []QueueKind{QueueKindInProcess, QueueKindRedis}

type QueueCapability string

// QueueCapabilityCrossEngine: engines on one backend share one schedule, and each due
// run reaches exactly one of them.
const QueueCapabilityCrossEngine QueueCapability = "cross-engine"

var QueueCapabilities = []QueueCapability{QueueCapabilityCrossEngine}

// QueueAdapter is the queue full port: the scheduling the engine uses plus the depth
// the metrics gauge reads.
type QueueAdapter interface {
	Queue
	Adapter[QueueCapability]
	Depth(ctx context.Context) int64
}

type LimiterKind string

const (
	LimiterKindInProcess LimiterKind = "in-process"
	LimiterKindRedis     LimiterKind = "redis"
)

var LimiterKinds = []LimiterKind{LimiterKindInProcess, LimiterKindRedis}

type LimiterCapability string

// LimiterCapabilityCrossEngine: engines on one backend draw from one budget per key.
const LimiterCapabilityCrossEngine LimiterCapability = "cross-engine"

var LimiterCapabilities = []LimiterCapability{LimiterCapabilityCrossEngine}

type LimiterAdapter interface {
	Limiter
	Adapter[LimiterCapability]
	Close() error
}

type TelemetryKind string

const (
	TelemetryKindInProcess TelemetryKind = "in-process"
	TelemetryKindRedis     TelemetryKind = "redis"
)

var TelemetryKinds = []TelemetryKind{TelemetryKindInProcess, TelemetryKindRedis}

type TelemetryCapability string

// TelemetryCapabilityCrossEngine: a frame published on one engine reaches subscribers
// on every engine sharing the backend.
const TelemetryCapabilityCrossEngine TelemetryCapability = "cross-engine"

var TelemetryCapabilities = []TelemetryCapability{TelemetryCapabilityCrossEngine}

type TelemetryAdapter interface {
	TelemetryBus
	Adapter[TelemetryCapability]
	Close() error
}

// RunnerTransportKind is how the engine reaches the code a run executes: the worker dials
// in over a socket, or the engine calls its URL. An embedder may add kinds of its own.
type RunnerTransportKind string

const (
	RunnerTransportKindConnect RunnerTransportKind = "connect"
	RunnerTransportKindServe   RunnerTransportKind = "serve"
)

// RunnerTransportKinds are the kinds every engine reaches runners through.
var RunnerTransportKinds = []RunnerTransportKind{RunnerTransportKindConnect, RunnerTransportKindServe}

type RunnerTransportCapability string

const (
	// RunnerTransportCapabilityDrain: a worker can stop taking new invokes while its
	// in-flight ones finish (runner.drain).
	RunnerTransportCapabilityDrain RunnerTransportCapability = "drain"
	// RunnerTransportCapabilityStreamChunks: a worker can stream token deltas mid-invoke.
	RunnerTransportCapabilityStreamChunks RunnerTransportCapability = "stream_chunks"
	// RunnerTransportCapabilityWorkerConcurrency: a worker's maxConcurrency bounds the
	// invokes in flight on it at once.
	RunnerTransportCapabilityWorkerConcurrency RunnerTransportCapability = "worker_concurrency"
)

var RunnerTransportCapabilities = []RunnerTransportCapability{
	RunnerTransportCapabilityDrain, RunnerTransportCapabilityStreamChunks, RunnerTransportCapabilityWorkerConcurrency,
}
