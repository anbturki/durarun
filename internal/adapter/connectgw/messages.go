// Package connectgw is the runner-initiated WebSocket transport: a runner with no
// inbound address dials the engine, registers, and receives invokes over the socket.
package connectgw

import (
	"encoding/json"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Subprotocol is duraton's own connect wire identity, negotiated on the WS handshake.
const Subprotocol = "duraton.connect.v0"

// Message types. A single in-process gateway needs only a greeting, a register,
// and a correlated invoke/result pair; ack messages and leasing are reserved for
// a multi-node future.
const (
	msgHello       = "hello"           // engine -> runner: greeting + heartbeat hint
	msgRegister    = "runner.register" // runner -> engine: identity + workflow manifest
	msgInvoke      = "invoke"          // engine -> runner: one replay pass (Envelope.ID correlates)
	msgResult      = "invoke.result"   // runner -> engine: pass result (echoes Envelope.ID)
	msgStreamChunk = "stream.chunk"    // runner -> engine: one token delta mid-invoke (fire-and-forget)
	msgAgentEvent  = "agent.event"     // runner -> engine: one agent-loop event mid-invoke (fire-and-forget)
	msgPing        = "ping"            // runner -> engine: app-level liveness probe
	msgPong        = "pong"            // engine -> runner: reply to msgPing
	msgDrain       = "runner.drain"    // runner -> engine: take no new invoke, finish in-flight ones
)

// Envelope is the generic transport frame. ID correlates an invoke with its
// result so one connection multiplexes many concurrent passes. LeaseID is
// reserved for per-invoke leasing under multi-gateway; unused in v0.
type Envelope struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	LeaseID string          `json:"leaseId,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type helloPayload struct {
	Protocol           string `json:"protocol"`
	ProtocolVersion    int    `json:"protocolVersion"`
	MinProtocolVersion *int   `json:"minProtocolVersion,omitempty"`
	MaxProtocolVersion *int   `json:"maxProtocolVersion,omitempty"`
	HeartbeatMs        int64  `json:"heartbeatMs"`
}

// registerPayload is a runner's identity and manifest. It carries no url: a connected
// runner has no inbound address.
type registerPayload struct {
	App                string `json:"app"`
	Runner             string `json:"runner,omitempty"`
	Runtime            string `json:"runtime,omitempty"`
	Language           string `json:"language,omitempty"`
	SDKName            string `json:"sdkName,omitempty"`
	Version            string `json:"version,omitempty"`
	Framework          string `json:"framework,omitempty"`
	Region             string `json:"region,omitempty"`
	ProtocolVersion    *int   `json:"protocolVersion,omitempty"`
	MinProtocolVersion *int   `json:"minProtocolVersion,omitempty"`
	MaxProtocolVersion *int   `json:"maxProtocolVersion,omitempty"`
	// BuildID and MaxConcurrency are optional; absent keeps v0.
	BuildID        string                      `json:"buildId,omitempty"`
	MaxConcurrency int                         `json:"maxConcurrency,omitempty"`
	Workflows      []protocol.RegisterWorkflow `json:"workflows"`
}

// resultPayload carries the runner's pass outcome using duraton's own HTTP
// status codes (200 done / 206 opcodes / 4xx-5xx error) so DecodeResult maps it
// identically to the HTTP transport.
type resultPayload struct {
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body"`
}

// streamChunkPayload is one token delta a runner emits during a streaming step,
// before the invoke result. It carries its own runId because the gateway keeps no
// invoke->run map; the engine appends it only after checking the run belongs to the
// connection's namespace. Fire-and-forget: no ack, and a lost frame costs live
// latency, never correctness (the step's durable result is the complete text).
type streamChunkPayload struct {
	RunID   string `json:"runId"`
	Step    string `json:"step"`
	Attempt int    `json:"attempt"`
	Index   int    `json:"index"`
	Delta   string `json:"delta"`
	TTFTMs  *int   `json:"ttftMs,omitempty"`
}

// agentEventPayload is one agent-loop event a runner emits during an invoke, carrying
// its own runId for the same reason streamChunkPayload does. Fire-and-forget on the
// same terms: the loop's durable steps are the record, and a lost frame costs a live
// viewer latency, never correctness.
type agentEventPayload struct {
	RunID string `json:"runId"`
	domain.AgentEventPayload
}
