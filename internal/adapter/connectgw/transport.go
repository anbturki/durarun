package connectgw

import (
	"context"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Transport is the connect kind of the RunnerTransport port: invokes
// go over the sockets this gateway holds.
func (g *Hub) Transport() domain.RunnerTransport { return connectTransport{client: g.Client()} }

type connectTransport struct{ client domain.RunnerClient }

func (connectTransport) Kind() domain.RunnerTransportKind { return domain.RunnerTransportKindConnect }

func (connectTransport) Capabilities() []domain.RunnerTransportCapability {
	return []domain.RunnerTransportCapability{
		domain.RunnerTransportCapabilityDrain,
		domain.RunnerTransportCapabilityStreamChunks,
		domain.RunnerTransportCapabilityWorkerConcurrency,
	}
}

func (connectTransport) Health(context.Context) error { return nil }

func (c connectTransport) Invoke(ctx context.Context, namespaceID string, target domain.ResolvedRunner, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return c.client.Invoke(ctx, namespaceID, target.URL, req)
}
