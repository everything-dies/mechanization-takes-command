// Package showtariff reads a city's parking tariff.
package showtariff

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input has no arguments beyond the city's tariff path.
type Input struct{}

// Resource is the requested tariff.
type Resource = tables.Tariff

// Output is the published tariff information.
type Output struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Validate accepts a request with only path parameters.
func Validate(_ Input) error { return nil }

// Authorize relies on the city's read grant.
func Authorize(_ platform.Identity, _ Resource, _ Input) error { return nil }

// Steps returns the tariff's public fields.
func Steps(_ context.Context, _ factory.Env, tariff Resource, _ Input) (Output, error) {
	return Output{ID: tariff.ID, Name: tariff.Name}, nil
}
