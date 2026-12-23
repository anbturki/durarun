package runnerclient_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/enginetest/porttest"
	"github.com/anbturki/durarun/internal/adapter/runnerclient"
	"github.com/anbturki/durarun/internal/adapter/signing"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/protocol"
)

const serveInvokeTimeout = 30 * time.Second

func TestRunnerTransportContract(t *testing.T) {
	porttest.RunRunnerTransportContract(t, func(*testing.T) porttest.RunnerTransportHarness {
		client := runnerclient.New(serveInvokeTimeout, signing.NewStub(), stubResolver{}, egress.NewInfrastructurePolicy())
		return porttest.RunnerTransportHarness{
			Transport:   client.Transport(),
			StartRunner: startServeRunner,
		}
	})
}

type servePeer struct{ target domain.ResolvedRunner }

func (p servePeer) Target() domain.ResolvedRunner { return p.target }

func (servePeer) Drain(t *testing.T) { t.Fatal("a serve runner has no drain") }

func startServeRunner(t *testing.T, opts porttest.RunnerPeerOptions) porttest.RunnerPeer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req protocol.InvokeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		answer := opts.Reply(ctx, req)
		if answer.Drop {
			dropConnection(w)
			return
		}
		w.WriteHeader(answer.Status)
		_, _ = w.Write(answer.Body)
	}))
	t.Cleanup(func() {
		cancel()
		srv.Close()
	})
	return servePeer{target: domain.ResolvedRunner{ID: "serve-runner", URL: srv.URL}}
}

func dropConnection(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}
