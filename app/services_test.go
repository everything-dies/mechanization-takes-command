package app_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	driverschema "github.com/fernandocamargo/contracts-experiment/service-contracts/services/driver-schema/client"
)

func TestConfiguredAndInjectedMountsShareBreakers(test *testing.T) {
	for _, mode := range []string{"configured", "injected"} {
		test.Run(mode, func(test *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				writer.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer server.Close()
			var clients []*app.DriverSchema
			mount := func(_ *factory.Runtime, _ *factory.Service, services app.Services) error {
				if !services.Has("driver-schema") || services.Has("optimizer") {
					return errors.New("unexpected configured dependencies")
				}
				policy := factory.Policy{Attempts: 2, Base: time.Millisecond, Failures: 2}
				clients = append(clients, services.WithPolicies(map[string]factory.Policy{"driver-schema": policy}).DriverSchema)
				return nil
			}
			var err error
			if mode == "configured" {
				deps := platform.Dependencies{Deployment: platform.Deployment{Services: map[string]string{"driver-schema": server.URL}}}
				_, err = app.Build(deps, mount, mount)
			} else {
				client, clientErr := app.NewDriverSchema(server.URL)
				if clientErr != nil {
					test.Fatal(clientErr)
				}
				_, err = factory.BuildWithServices(platform.Dependencies{}, app.Services{DriverSchema: client}, mount, mount)
			}
			if err != nil {
				test.Fatal(err)
			}
			for index, want := range []error{platform.ErrUnavailable, factory.ErrBreakerOpen} {
				client := clients[index]
				if policy := client.Policy(); policy.Timeout != 5*time.Second || policy.Dependency != "driver-schema" {
					test.Fatalf("lost service defaults: %+v", policy)
				}
				_, err = client.GetGroup(test.Context(), driverschema.GetGroupParams{ID: "central"})
				if !errors.Is(err, want) || calls.Load() != 2 {
					test.Fatalf("mount %d: error %v, requests %d", index, err, calls.Load())
				}
			}
		})
	}
}
