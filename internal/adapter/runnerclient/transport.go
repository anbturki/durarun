package runnerclient

import (
	"context"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/protocol"
)

// Transport is the serve kind of the RunnerTransport port: the engine
// calls the runner's URL.
func (c *HTTPClient) Transport() domain.RunnerTransport { return serveTransport{client: c} }

type serveTransport struct{ client *HTTPClient }

func (serveTransport) Kind() domain.RunnerTransportKind { return domain.RunnerTransportKindServe }

func (serveTransport) Capabilities() []domain.RunnerTransportCapability { return nil }

func (serveTransport) Health(context.Context) error { return nil }

func (s serveTransport) Invoke(ctx context.Context, namespaceID string, target domain.ResolvedRunner, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	return s.client.Invoke(ctx, namespaceID, target.URL, req)
}
