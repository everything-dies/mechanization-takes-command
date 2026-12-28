// Package activatepromotion activates an off-peak parking promotion for a price pilot.
package activatepromotion

import (
	"context"
	"math"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input is the officer's activation request and the garage's consent.
type Input struct {
	PilotID              string `json:"-" path:"id"`
	Sequence             int64  `json:"sequence"`
	Spaces               int64  `json:"spaces"`
	ContributionPerSpace int64  `json:"contributionPerSpace"`
	GarageConsented      bool   `json:"garageConsented"`
}

// State is the activation plan before it is committed.
type State struct {
	Request      Input  `json:"request"`
	PilotID      string `json:"pilotId"`
	Officer      string `json:"officer"`
	Capacity     int64  `json:"capacity"`
	Contribution int64  `json:"contribution"`
}

// Output confirms the activated promotion.
type Output = parking.Promotion

// Validate requires a sequence, capacity and a contribution that fits in cents.
func Validate(input Input) error {
	switch {
	case input.Sequence <= 0:
		return platform.FieldError{Field: "sequence", Message: "must be positive"}
	case input.Spaces <= 0:
		return platform.FieldError{Field: "spaces", Message: "must be positive"}
	case input.ContributionPerSpace <= 0 || input.ContributionPerSpace > math.MaxInt64/input.Spaces:
		return platform.FieldError{Field: "contributionPerSpace", Message: "must yield a positive supported total"}
	default:
		return nil
	}
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Same identifies the activation request including its pilot.
func Same(input Input) any {
	return struct {
		PilotID string
		Request Input
	}{input.PilotID, input}
}

// Begin records the request and its pricing officer.
func Begin(caller platform.Identity, input Input) State {
	return State{Request: input, PilotID: input.PilotID, Officer: caller.UserID}
}

// StepPlanCapacity prepares the number of eligible spaces.
func StepPlanCapacity(_ context.Context, _ app.Services, _ string, state *State) error {
	state.Capacity = state.Request.Spaces
	return nil
}

// UndoPlanCapacity records the release of the staged capacity for the pilot.
func UndoPlanCapacity(ctx context.Context, services app.Services, key string, state State) error {
	services.Logger.Log(ctx, "promotion.capacity-released", map[string]any{"stepKey": key, "pilot": state.PilotID, "spaces": state.Capacity})
	return nil
}

// StepPlanFunding calculates the city's total contribution.
func StepPlanFunding(_ context.Context, _ app.Services, _ string, state *State) error {
	state.Contribution = state.Capacity * state.Request.ContributionPerSpace
	return nil
}

// UndoPlanFunding records the release of the staged funding for the pilot.
func UndoPlanFunding(ctx context.Context, services app.Services, key string, state State) error {
	services.Logger.Log(ctx, "promotion.funding-released", map[string]any{"stepKey": key, "pilot": state.PilotID, "contribution": state.Contribution})
	return nil
}

// StepCheckConsent refuses activation when the garage has declined.
func StepCheckConsent(_ context.Context, _ app.Services, _ string, state *State) error {
	if !state.Request.GarageConsented {
		return platform.ErrRejected
	}
	return nil
}

// Finish stores and publishes the activated promotion in one transaction.
func Finish(_ context.Context, env factory.Env, id string, state State) (Output, error) {
	promotion := Output{ID: id, Status: "active", Contribution: state.Contribution}
	if _, err := env.Tx.Put("promotions", id, promotion, platform.Absent); err != nil {
		return Output{}, err
	}
	event := parking.HistoryEvent{PilotID: state.PilotID, Sequence: state.Request.Sequence, Officer: state.Officer, Promotion: promotion}
	return promotion, env.Publish("pilot.promotion-history", event)
}

// Audit identifies the change committed by this feature.
func Audit(_ State, output Output) factory.Change {
	return factory.Change{Subject: "promotions/" + output.ID}
}
