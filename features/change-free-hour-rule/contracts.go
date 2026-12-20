// Package changefreehourrule updates a city's free hour parking rule.
package changefreehourrule

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input gives the new number of free parking minutes.
type Input struct {
	Minutes int64 `json:"minutes"`
}

// Resource is the rule referenced by the request.
type Resource = tables.FreeHourRule

// Output identifies the rule and its new duration.
type Output struct {
	ID      string `json:"id"`
	Minutes int64  `json:"minutes"`
}

// Validate requires a nonnegative duration.
func Validate(input Input) error {
	if input.Minutes < 0 {
		return platform.FieldError{Field: "minutes", Message: "must not be negative"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Resource, _ Input) error { return nil }

// Apply updates the rule and stages its change event in the same transaction.
func Apply(_ context.Context, env factory.Env, rule Resource, input Input) (Resource, Output, error) {
	rule.Minutes = input.Minutes
	output := Output{ID: rule.ID, Minutes: rule.Minutes}
	return rule, output, env.Publish("free-hour-rule.changed", output)
}
