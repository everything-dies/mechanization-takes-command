// Package approvetariff records a pricing officer's approval of a tariff.
package approvetariff

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input identifies the approval and gives the approved hourly rate in cents.
type Input struct {
	ID     string `json:"-" path:"id"`
	Hourly int64  `json:"hourly"`
}

// Resource is a tariff proposal assigned to one pricing officer.
type Resource struct {
	Officer string `json:"officer"`
	Hourly  int64  `json:"hourly"`
}

// Output identifies the final approval and its hourly rate.
type Output struct {
	ID     string `json:"id"`
	Hourly int64  `json:"hourly"`
}

// Validate requires a positive hourly rate.
func Validate(input Input) error {
	if input.Hourly <= 0 {
		return platform.FieldError{Field: "hourly", Message: "must be positive"}
	}
	return nil
}

// Authorize checks which officer can approve the proposal.
func Authorize(caller platform.Identity, proposal Resource, _ Input) error {
	if caller.UserID != proposal.Officer {
		return factory.Forbidden("this approval is assigned to another pricing officer")
	}
	return nil
}

// Same binds the idempotency key to the proposal and its hourly rate.
func Same(input Input) any {
	return Output(input)
}

// Steps records the rate and stages the approval event together.
func Steps(_ context.Context, env factory.Env, proposal Resource, input Input) (Output, error) {
	if err := env.Tx.Lock("tariff_approvals", input.ID); err != nil {
		return Output{}, err
	}
	if _, err := env.Tx.Get("tariff_approvals", input.ID, &proposal); err != nil {
		return Output{}, err
	}
	if err := Authorize(env.Caller, proposal, input); err != nil {
		return Output{}, err
	}
	if proposal.Hourly != 0 {
		return Output{}, factory.Conflict("this tariff has already been approved")
	}
	proposal.Hourly = input.Hourly
	if _, err := env.Tx.Put("tariff_approvals", input.ID, proposal, platform.Any); err != nil {
		return Output{}, err
	}
	output := Output(input)
	return output, env.Publish("tariff.approved", output)
}

// Audit identifies the change committed by this feature.
func Audit(_ Input, output Output) factory.Change {
	return factory.Change{Subject: "tariff_approvals/" + output.ID, Detail: map[string]any{"hourly": output.Hourly}}
}
