package factory

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

func TestInvalidGeoJSONAnswersBadRequestWithField(test *testing.T) {
	type input struct{ Area platform.Area }
	dependencies := platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"reader": {UserID: "reader", Tenant: "lisbon"}},
	}
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[input, struct{}, struct{}]{
			Name: "zone", Route: "POST /zones", ReadOnly: true,
			Validate:  func(input) error { return errors.New("validation ran after a decode error") },
			Authorize: func(platform.Identity, struct{}, input) error { return nil },
			Steps:     func(context.Context, Env, struct{}, input) (struct{}, error) { return struct{}{}, nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	request := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/zones", strings.NewReader(`{"area":{"type":"Point","coordinates":[1,2]}}`))
	request.Header.Set("Authorization", "Bearer reader")
	reply := httptest.NewRecorder()
	service.HTTP.ServeHTTP(reply, request)
	if reply.Code != http.StatusBadRequest || !strings.Contains(reply.Body.String(), "area: must be a GeoJSON") {
		test.Fatalf("invalid geometry returned %d %s", reply.Code, reply.Body)
	}
}
