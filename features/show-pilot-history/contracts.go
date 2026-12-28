// Package showpilothistory reads the promotions a pricing officer manages in a pilot.
package showpilothistory

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input has no arguments beyond the pilot path.
type Input struct{}

// Resource is the pilot history maintained by the projection.
type Resource = parking.PilotHistory

// Output contains the pilot's promotions and an optional active count.
type Output struct {
	Promotions  []parking.Promotion `json:"promotions"`
	ActiveCount *int                `json:"activeCount,omitempty"`
}

// Validate accepts a request with only a path parameter.
func Validate(_ Input) error { return nil }

// Authorize checks who manages the pilot.
func Authorize(caller platform.Identity, history Resource, _ Input) error {
	if history.Officer != caller.UserID {
		return factory.Forbidden("this history belongs to another pricing officer")
	}
	return nil
}

// Steps returns the stored promotions in their history order.
func Steps(_ context.Context, _ factory.Env, history Resource, _ Input) (Output, error) {
	return Output{Promotions: history.Promotions}, nil
}

// Optional adds a summary of the active promotions.
func Optional(_ context.Context, _ app.Services, history Resource, _ Input, output *Output) error {
	active := 0
	for _, promotion := range history.Promotions {
		if promotion.Status == "active" {
			active++
		}
	}
	output.ActiveCount = &active
	return nil
}
