package factory

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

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

// NewServiceHTTPClient binds a Go service client to its base URL.
func NewServiceHTTPClient(serverURL string) (platform.HTTPClient, error) {
	if _, err := url.ParseRequestURI(serverURL); err != nil {
		return nil, err
	}
	return serviceHTTPClient{baseURL: strings.TrimRight(serverURL, "/"), client: &http.Client{Transport: platform.ServiceHTTPTransport(), CheckRedirect: serviceCheckRedirect}}, nil
}
