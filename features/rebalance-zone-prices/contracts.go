// Package rebalancezoneprices rebalances a parking zone's hourly rate.
package rebalancezoneprices

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input identifies the zone and its occupancy percentage.
type Input struct {
	ZoneID           string  `json:"-" path:"zoneId"`
	OccupancyPercent float64 `json:"occupancyPercent"`
}

// State holds the request sent to the rebalance sink.
type State struct {
	RunID            string  `json:"runId"`
	City             string  `json:"city"`
	ZoneID           string  `json:"zoneId"`
	OccupancyPercent float64 `json:"occupancyPercent"`
}

// Event carries the hourly rate in cents for one run.
type Event struct {
	RunID      string `json:"runId"`
	HourlyRate int    `json:"hourlyRate"`
}

// Result contains the rebalanced hourly rate in cents.
type Result struct {
	HourlyRate int `json:"hourlyRate"`
}

// Validate checks the zone and occupancy.
func Validate(input Input) error {
	if strings.TrimSpace(input.ZoneID) == "" {
		return platform.FieldError{Field: "zoneId", Message: "is required"}
	}
	if input.OccupancyPercent < 0 || input.OccupancyPercent > 100 {
		return platform.FieldError{Field: "occupancyPercent", Message: "must be between 0 and 100"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(platform.Identity, Input) error { return nil }

// Same ties the idempotency key to the zone and occupancy.
func Same(input Input) any { return []any{input.ZoneID, input.OccupancyPercent} }

// Begin stages the rebalance request in the submission transaction.
func Begin(_ context.Context, env factory.Env, id string, input Input) (State, error) {
	state := State{RunID: id, City: env.Caller.Tenant, ZoneID: input.ZoneID, OccupancyPercent: input.OccupancyPercent}
	return state, env.Publish("zone-rebalance.requested", state)
}

// Correlate identifies the run to complete.
func Correlate(event Event) string { return event.RunID }

// Complete records the rate and stages the city notification.
func Complete(_ context.Context, env factory.Env, state State, event Event) (Result, error) {
	if event.HourlyRate <= 0 {
		return Result{}, platform.FieldError{Field: "hourlyRate", Message: "must be a positive number of cents"}
	}
	result := Result{HourlyRate: event.HourlyRate}
	return result, env.Publish("zone-prices.rebalanced", struct {
		RunID  string `json:"runId"`
		City   string `json:"city"`
		ZoneID string `json:"zoneId"`
		Result
	}{state.RunID, env.Caller.Tenant, state.ZoneID, result})
}

func Audit(state State, result Result) factory.Change {
	return factory.Change{Subject: "zones/" + state.ZoneID, Detail: map[string]any{"hourlyRate": result.HourlyRate}}
}
