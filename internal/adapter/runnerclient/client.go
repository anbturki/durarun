// Package runnerclient is the outbound HTTP-inversion adapter: it POSTs an
// InvokeRequest to a runner and decodes its 200/206 response.
package runnerclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/anbturki/durarun/domain"
	"github.com/anbturki/durarun/internal/egress"
	"github.com/anbturki/durarun/protocol"
)

// HTTPClient drives runner invocations over HTTP.
type HTTPClient struct {
	http     *http.Client
	signer   domain.Signer
	resolver domain.InvokeKeyResolver
}

var _ domain.RunnerClient = (*HTTPClient)(nil)

// New returns a runner client with the given per-request timeout, signer, key resolver,
// and egress policy. The runner URL is read from the runner registry, so it dials through
// the policy; pass an infrastructure policy, since
// a runner on a private address is the normal deployment and only never-legitimate
// destinations should be refused. The transport is otel-wrapped so the outbound invoke is a client span
// (no-op when tracing is off); the traceparent also rides the body for the WebSocket
// transport.
func New(timeout time.Duration, signer domain.Signer, resolver domain.InvokeKeyResolver, policy egress.Policy) *HTTPClient {
	base := &http.Transport{DialContext: policy.DialContext}
	return &HTTPClient{
		http: &http.Client{
			Timeout:   timeout,
			Transport: otelhttp.NewTransport(base),
			// A runner's invoke URL is tenant-controlled, same as the webhook and
			// OAuth-refresh clients. Without this, a redirect response carries the
			// signed X-Duraton-Signature header (and, on 307/308, the signed body)
			// to whatever host the redirect names - each hop is re-validated by
			// policy.DialContext, but NewInfrastructurePolicy is deliberately
			// permissive, so a redirect is otherwise a working pivot to any internal
			// host that isn't itself a metadata endpoint.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		signer:   signer,
		resolver: resolver,
	}
}

// Invoke POSTs the request to runnerURL and returns the decoded result. The signature is
// computed with the keys resolved for the run's namespace.
func (c *HTTPClient) Invoke(ctx context.Context, namespaceID, runnerURL string, req protocol.InvokeRequest) (protocol.InvokeResult, error) {
	req.Ctx.InvokeID = rand.Text()
	body, err := json.Marshal(req)
	if err != nil {
		return protocol.InvokeResult{}, fmt.Errorf("encode invoke: %w", err)
	}

	keys, err := c.resolver.InvokeKeys(ctx, namespaceID, "")
	if err != nil {
		return protocol.InvokeResult{}, fmt.Errorf("resolve invoke signing keys: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, runnerURL, bytes.NewReader(body))
	if err != nil {
		return protocol.InvokeResult{}, fmt.Errorf("build invoke request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(protocol.VersionHeader, strconv.Itoa(protocol.Version))
	if name, value := c.signer.Sign(keys, body); name != "" {
		httpReq.Header.Set(name, value)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return protocol.InvokeResult{}, fmt.Errorf("invoke runner: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxMessageBytes+1))
	if err != nil {
		return protocol.InvokeResult{}, fmt.Errorf("read invoke response: %w", err)
	}
	if len(respBody) > protocol.MaxMessageBytes {
		return protocol.InvokeResult{}, &domain.OutputTooLargeError{Step: protocol.CutStep(respBody), LimitBytes: protocol.MaxMessageBytes}
	}
	return DecodeResult(resp.StatusCode, respBody)
}
