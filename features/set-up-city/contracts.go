// Package setupcity creates a city in the deployment region.
package setupcity

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input describes the city to create.
type Input struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Validate requires a city identifier and name.
func Validate(input Input) error {
	if input.ID == "" || strings.TrimSpace(input.ID) != input.ID ||
		input.ID == platform.EveryTenant || input.ID == platform.RegionalTenant {
		return platform.FieldError{Field: "id", Message: "must identify a city"}
	}
	if strings.TrimSpace(input.Name) == "" {
		return platform.FieldError{Field: "name", Message: "is required"}
	}
	return nil
}

// Authorize relies on the regional role declared on the route.
func Authorize(platform.Identity, Input) error { return nil }

// Process registers the city in the deployment region.
func Process(ctx context.Context, env factory.Env, input Input) error {
	_, err := tables.Tenants.Put(ctx, env.Tx, tables.Tenant{ID: input.ID, Region: env.Region(), Name: input.Name}, platform.Absent)
	return err
}

// Output is empty because the background work returns only an error.
type Output = struct{}

// Audit identifies the city created by this feature.
func Audit(input Input, _ Output) factory.Change {
	return factory.Change{Subject: "tenants/" + input.ID}
}
