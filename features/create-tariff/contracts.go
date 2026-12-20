// Package createtariff creates draft tariffs for a city.
package createtariff

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/flags"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input describes a draft tariff and its optional event surcharge.
type Input struct {
	Name           string `json:"name"`
	EventSurcharge *int64 `json:"eventSurcharge"`
}

// Output identifies the new tariff.
type Output struct {
	ID string `json:"id"`
}

// Validate checks the tariff name and surcharge amount.
func Validate(input Input) error {
	if strings.TrimSpace(input.Name) == "" {
		return platform.FieldError{Field: "name", Message: "is required"}
	}
	if input.EventSurcharge != nil && *input.EventSurcharge < 0 {
		return platform.FieldError{Field: "eventSurcharge", Message: "must be nonnegative"}
	}
	return nil
}

// Restrict checks whether the city allows an event surcharge.
func Restrict(flagValues factory.Flags, input Input) error {
	if input.EventSurcharge != nil && !flagValues.On(flags.EventSurcharge) {
		return platform.FieldError{Field: "eventSurcharge", Message: "is not available for this city"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Steps stores a new draft tariff in the city.
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) {
	row := tables.Tariff{ID: env.NewID(), Name: input.Name, Status: "draft"}
	row.UpdatedAt.Time, row.UpdatedAt.Valid = env.Clock.Now(), true
	if input.EventSurcharge != nil {
		row.EventSurcharge = *input.EventSurcharge
	}
	stored, err := tables.Tariffs.Put(ctx, env.Tx, row, platform.Absent)
	return Output{ID: stored.ID}, err
}

// Audit identifies the change committed by this feature.
func Audit(_ Input, output Output) factory.Change {
	return factory.Change{Subject: "tariffs/" + output.ID}
}
