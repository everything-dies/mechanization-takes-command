// Package changetariff changes the name of a city's tariff.
package changetariff

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input names the tariff.
type Input struct {
	Name string `json:"name"`
}

// Resource is the tariff referenced by the request.
type Resource = tables.Tariff

// Output identifies the renamed tariff.
type Output struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Validate requires a name for the tariff.
func Validate(input Input) error {
	if strings.TrimSpace(input.Name) == "" {
		return platform.FieldError{Field: "name", Message: "is required"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Resource, _ Input) error { return nil }

// Apply renames the tariff.
func Apply(_ context.Context, env factory.Env, resource Resource, input Input) (Resource, Output, error) {
	resource.Name = input.Name
	resource.UpdatedAt.Time = env.Clock.Now()
	return resource, Output{ID: resource.ID, Name: resource.Name}, nil
}
