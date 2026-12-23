package connectgw

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/protocol"
)

func TestRunnerTransportContract(t *testing.T) {
	porttest.RunRunnerTransportContract(t, func(t *testing.T) porttest.RunnerTransportHarness {
		gw, store, wsURL := newTestHub(t)
		return porttest.RunnerTransportHarness{
			Transport: gw.Transport(),
			Expected: []domain.RunnerTransportCapability{
				domain.RunnerTransportCapabilityDrain,
				domain.RunnerTransportCapabilityStreamChunks,
				domain.RunnerTransportCapabilityWorkerConcurrency,
			},
			StartRunner: func(t *testing.T, opts porttest.RunnerPeerOptions) porttest.RunnerPeer {
				runner := "transport-" + t.Name()
				peer := dialContractPeer(t, wsURL, registerPayload{
					App: "app", Runner: runner, MaxConcurrency: opts.MaxConcurrency,
					Workflows: []protocol.RegisterWorkflow{{Name: "wf"}},
				}, opts.Reply)
				peer.target = domain.ResolvedRunner{ID: runner, URL: waitResolve(t, store, "app", runner)}
				return peer
			},
		}
	})
}

type contractPeer struct {
	ws     *websocket.Conn
	ctx    context.Context
	target domain.ResolvedRunner
}

func (p *contractPeer) Target() domain.ResolvedRunner { return p.target }

func (p *contractPeer) Drain(t *testing.T) {
	t.Helper()
	if err := wsjson.Write(p.ctx, p.ws, Envelope{Type: msgDrain}); err != nil {
		t.Fatalf("send runner.drain: %v", err)
	}
}

// dialContractPeer registers a runner and answers each invoke on its own goroutine, so a
// reply that blocks never holds back another invoke on the same socket.
func dialContractPeer(t *testing.T, wsURL string, reg registerPayload, reply func(context.Context, protocol.InvokeRequest) porttest.RunnerReply) *contractPeer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ws, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{Subprotocols: []string{Subprotocol}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ws.SetReadLimit(-1)
	t.Cleanup(func() { _ = ws.CloseNow() })
	var hello Envelope
	if err := wsjson.Read(ctx, ws, &hello); err != nil || hello.Type != msgHello {
		t.Fatalf("hello = %+v, %v", hello, err)
	}
	payload, _ := json.Marshal(reg)
	if err := wsjson.Write(ctx, ws, Envelope{Type: msgRegister, Payload: payload}); err != nil {
		t.Fatalf("send register: %v", err)
	}
	go func() {
		for {
			var env Envelope
			if err := wsjson.Read(ctx, ws, &env); err != nil {
				return
			}
			if env.Type != msgInvoke {
				continue
			}
			go answerInvoke(ctx, ws, env, reply)
		}
	}()
	return &contractPeer{ws: ws, ctx: ctx}
}

func answerInvoke(ctx context.Context, ws *websocket.Conn, env Envelope, reply func(context.Context, protocol.InvokeRequest) porttest.RunnerReply) {
	var req protocol.InvokeRequest
	_ = json.Unmarshal(env.Payload, &req)
	answer := reply(ctx, req)
	if answer.Drop {
		_ = ws.CloseNow()
		return
	}
	body, _ := json.Marshal(resultPayload{Status: answer.Status, Body: answer.Body})
	_ = wsjson.Write(ctx, ws, Envelope{Type: msgResult, ID: env.ID, Payload: body})
}
