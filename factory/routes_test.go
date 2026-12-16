package factory

import (
	"context"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestBuildUsesServeMuxRouteConflicts(test *testing.T) {
	for _, scenario := range []struct {
		name    string
		first   string
		second  string
		message string
	}{
		{"same route", "GET /orders/{id}", "GET /orders/{id}", "conflicts"},
		{"equal parameter patterns", "GET /orders/{id}", "GET /orders/{order}", "conflicts"},
		{"overlapping parameter patterns", "GET /orders/{id}/details", "GET /orders/current/{tab}", "conflicts"},
		{"equal subtree patterns", "GET /orders/{rest...}", "GET /orders/", "conflicts"},
		{"more specific methods", "GET /orders/{id}", "HEAD /orders/{order}", ""},
		{"more specific path", "GET /orders/{id}", "GET /orders/current", ""},
		{"host takes precedence", "GET /orders/{id}/details", "GET example.com/orders/current/{tab}", ""},
		{"invalid parameter", "GET /orders/{id}", "GET /orders/{id", "parsing"},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			mount := func(route string) Mount {
				return func(runtime *Runtime, service *Service) error {
					return Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
						Name: route, Route: route,
						Validate:  func(struct{}) error { return nil },
						Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
						Steps:     func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
					})
				}
			}
			service, err := Build(platform.Dependencies{}, mount(scenario.first), mount(scenario.second))
			if scenario.message == "" {
				if err != nil || service.HTTP == nil {
					test.Fatalf("valid patterns failed to build: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), scenario.message) || !strings.Contains(err.Error(), scenario.second) || service.HTTP != nil {
				test.Fatalf("wanted a build error naming %q, got %v", scenario.second, err)
			}
		})
	}
}
