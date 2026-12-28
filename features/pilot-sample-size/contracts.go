// Package pilotsamplesize requests the sample size of a city parking price pilot.
package pilotsamplesize

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	experimentation "github.com/fernandocamargo/contracts-experiment/service-contracts/services/experimentation/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input identifies the pilot and the smallest occupancy effect it should measure.
type Input struct {
	PilotID       string  `json:"-" path:"pilotId"`
	MinimumEffect float64 `json:"minimumEffect"`
}

// State holds the request and its outside job ID.
type State struct {
	City          string  `json:"city"`
	PilotID       string  `json:"pilotId"`
	MinimumEffect float64 `json:"minimumEffect"`
	JobID         string  `json:"jobId,omitempty"`
}

// Result is the number of observations the pilot needs.
type Result struct {
	SampleSize int32 `json:"sampleSize"`
}

// Validate checks the pilot and its occupancy effect fraction.
func Validate(input Input) error {
	if strings.TrimSpace(input.PilotID) == "" {
		return platform.FieldError{Field: "pilotId", Message: "is required"}
	}
	if input.MinimumEffect <= 0 || input.MinimumEffect > 1 {
		return platform.FieldError{Field: "minimumEffect", Message: "must be greater than 0 and at most 1"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(platform.Identity, Input) error { return nil }

// Same ties the idempotency key to both the pilot path and the requested effect.
func Same(input Input) any {
	return State{PilotID: input.PilotID, MinimumEffect: input.MinimumEffect}
}

// Begin prepares the sample-size calculation for the caller's city.
func Begin(_ context.Context, env factory.Env, _ string, input Input) (State, error) {
	return State{City: env.Caller.Tenant, PilotID: input.PilotID, MinimumEffect: input.MinimumEffect}, nil
}

// Dispatch starts the outside job and remembers its ID.
func Dispatch(ctx context.Context, services app.Services, key string, state *State) error {
	if services.Experimentation == nil {
		return platform.ErrUnavailable
	}
	response, err := services.Experimentation.StartSampleSize(ctx, &experimentation.SampleSizeRequest{
		Key: key, City: state.City, PilotId: state.PilotID, MinimumEffect: state.MinimumEffect,
	})
	if err != nil {
		return err
	}
	job, ok := response.(*experimentation.SampleSizeJob)
	if !ok || job.JobId == "" {
		return platform.ErrUnavailable
	}
	state.JobID = job.JobId
	return nil
}

// Poll reads the current outcome of the outside job.
func Poll(ctx context.Context, services app.Services, state State) (factory.PollOutcome[Result], error) {
	if services.Experimentation == nil {
		return factory.PollOutcome[Result]{}, platform.ErrUnavailable
	}
	response, err := services.Experimentation.PollSampleSize(ctx, experimentation.PollSampleSizeParams{JobId: state.JobID})
	if err != nil {
		return factory.PollOutcome[Result]{}, err
	}
	if outcome, ok := response.(*experimentation.SampleSizeOutcome); ok {
		switch outcome.State {
		case experimentation.SampleSizeOutcomeStatePending:
			return factory.PollOutcome[Result]{Status: factory.PollPending}, nil
		case experimentation.SampleSizeOutcomeStateDone:
			if size, ok := outcome.SampleSize.Get(); ok && size > 0 {
				return factory.PollOutcome[Result]{Status: factory.PollDone, Result: Result{SampleSize: size}}, nil
			}
		case experimentation.SampleSizeOutcomeStateFailed:
			return factory.PollOutcome[Result]{Status: factory.PollFailed, Reason: "sample_size_failed"}, nil
		}
	}
	return factory.PollOutcome[Result]{}, platform.ErrUnavailable
}

// Apply records the reviewed sample size on the pilot.
func Apply(ctx context.Context, env factory.Env, state State, result Result) error {
	pilot, err := tables.PricePilots.GetForUpdate(ctx, env.Tx, state.PilotID)
	if err != nil {
		return err
	}
	pilot.SampleSize.Int32, pilot.SampleSize.Valid = result.SampleSize, true
	_, err = tables.PricePilots.Put(ctx, env.Tx, pilot, pilot.Version)
	return err
}

// Discard leaves the pilot unchanged.
func Discard(context.Context, factory.Env, State, Result) error { return nil }

func Audit(state State, result Result) factory.Change {
	return factory.Change{Subject: "price-pilots/" + state.PilotID, Detail: map[string]any{
		"sampleSize": result.SampleSize, "minimumEffect": state.MinimumEffect, "jobId": state.JobID,
	}}
}
