// Package changedailycap changes the daily cap on a parking tariff.
package changedailycap

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input supplies the daily cap in cents.
type Input struct {
	DailyCap int64 `json:"dailyCap"`
}

// Resource is the tariff the officer is changing.
type Resource = tables.Tariff

// Output identifies the tariff and its new daily cap.
type Output struct {
	ID       string `json:"id"`
	DailyCap int64  `json:"dailyCap"`
}

// Validate requires a positive daily cap.
func Validate(input Input) error {
	if input.DailyCap <= 0 {
		return platform.FieldError{Field: "dailyCap", Message: "must be positive"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Resource, _ Input) error { return nil }

// Apply sets the daily cap on the version the officer read.
func Apply(_ context.Context, env factory.Env, tariff Resource, input Input) (Resource, Output, error) {
	tariff.DailyCap.Int64, tariff.DailyCap.Valid = input.DailyCap, true
	tariff.UpdatedAt.Time = env.Clock.Now()
	return tariff, Output{ID: tariff.ID, DailyCap: input.DailyCap}, nil
}
