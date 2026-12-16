package platform

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// HTTPClient performs a service request using the shared outside transport.
type HTTPClient interface {
	Do(context.Context, string, ...string) (int, io.ReadCloser, error)
}

type serviceHTTPClient struct {
	baseURL string
	client  *http.Client
}

func (client serviceHTTPClient) Do(ctx context.Context, method string, path ...string) (int, io.ReadCloser, error) {
	parts := make([]string, len(path))
	for index := range path {
		parts[index] = url.PathEscape(path[index])
	}
	request, err := http.NewRequestWithContext(ctx, method, client.baseURL+"/"+strings.Join(parts, "/"), nil)
	if err != nil {
		return 0, nil, err
	}
	response, err := client.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, response.Body, nil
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

// NewServiceHTTPClient creates a client over the shared outside transport.
func NewServiceHTTPClient(serverURL string) (HTTPClient, error) {
	if _, err := url.ParseRequestURI(serverURL); err != nil {
		return nil, err
	}
	return serviceHTTPClient{baseURL: strings.TrimRight(serverURL, "/"), client: &http.Client{Transport: ServiceHTTPTransport()}}, nil
}
