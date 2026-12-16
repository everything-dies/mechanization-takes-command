// Package estimatetariff forwards a tariff estimate to the rate optimizer.
package estimatetariff

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	optimizer "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
)

// Input contains the request values sent to the optimizer.
type Input struct {
	TariffID   string `path:"id"`
	FacilityID string `json:"facilityId"`
	Days       int32  `json:"days"`
}

// Output contains the expected revenue and occupancy.
type Output struct {
	Revenue   float64 `json:"revenue"`
	Occupancy float64 `json:"occupancy"`
}

// Validate checks the optimizer request.
func Validate(input Input) error {
	if input.TariffID == "" || input.FacilityID == "" || input.Days < 1 {
		return platform.FieldError{Field: "days", Message: "tariff, facility and positive days are required"}
	}
	return nil
}

// Authorize relies on the caller's read access to tariff estimates.
func Authorize(platform.Identity, Input) error { return nil }

// Ask gets the estimate without opening a store transaction.
func Ask(ctx context.Context, services factory.Services, input Input) (Output, error) {
	result, err := services.Optimizer.EstimateRates(ctx, &optimizer.EstimateRequest{FacilityId: input.FacilityID, Days: input.Days})
	if err != nil {
		return Output{}, err
	}
	response := result.(*optimizer.EstimateResponse)
	return Output{Revenue: response.Revenue, Occupancy: response.Occupancy}, nil
}
