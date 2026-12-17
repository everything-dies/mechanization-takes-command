package platform

import (
	"context"
	"io"
	"net/http"
)

// HTTPClient performs a service request using the shared outside transport.
type HTTPClient interface {
	Do(context.Context, string, ...string) (int, io.ReadCloser, error)
}

type traceTransport struct{ transport http.RoundTripper }

func (transport traceTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	if traceID := TraceID(request.Context()); traceID != "" {
		request.Header.Set(TraceHeader, traceID)
	}
	return transport.transport.RoundTrip(request)
}

// ServiceHTTPTransport returns the shared transport for outside HTTP services.
func ServiceHTTPTransport() http.RoundTripper {
	return traceTransport{transport: &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, DisableKeepAlives: true}}
}
