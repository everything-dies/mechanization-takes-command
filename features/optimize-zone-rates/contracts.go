// Package optimizezonerates requests a parking rate plan for a city zone.
package optimizezonerates

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	optimizer "github.com/fernandocamargo/contracts-experiment/service-contracts/services/optimizer/client"
)

// Input identifies the parking zone.
type Input struct {
	ZoneID string `json:"-" path:"zoneId"`
}

// State holds the identifiers needed by the optimizer and the notification.
type State struct {
	RunID  string `json:"runId"`
	City   string `json:"city"`
	ZoneID string `json:"zoneId"`
}

// Callback is the reference to the rate plan uploaded by the optimizer.
type Callback = factory.StoredFile

// Result identifies the uploaded rate plan.
type Result struct {
	File factory.StoredFile `json:"file"`
}

// Validate requires a zone ID.
func Validate(input Input) error {
	if strings.TrimSpace(input.ZoneID) == "" {
		return platform.FieldError{Field: "zoneId", Message: "is required"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(platform.Identity, Input) error { return nil }

// Same ties the idempotency key to the zone.
func Same(input Input) any { return input.ZoneID }

// Begin saves the run, city and zone IDs for dispatch.
func Begin(_ context.Context, env factory.Env, id string, input Input) (State, error) {
	return State{RunID: id, City: env.Caller.Tenant, ZoneID: input.ZoneID}, nil
}

// Dispatch requests the rate plan with the run's stable dispatch key.
func Dispatch(ctx context.Context, services app.Services, key string, state *State) error {
	if services.Optimizer == nil {
		return platform.ErrUnavailable
	}
	_, err := services.Optimizer.OptimizeZoneRates(ctx, &optimizer.OptimizeZoneRatesRequest{
		Key: key, RunId: state.RunID, City: state.City, ZoneId: state.ZoneID,
	})
	return err
}

// Complete records the file reference and stages the city notification.
func Complete(_ context.Context, env factory.Env, state State, callback Callback) (Result, error) {
	return Result{File: callback}, env.Publish("zone-rates.optimized", state)
}

func Audit(state State, _ Result) factory.Change {
	return factory.Change{Subject: "zones/" + state.ZoneID}
}
