// Package review supplies the review contract for lifecycle tests.
package review

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct{}

type State struct{}

type Result struct{}

func Validate(input Input) error {
	return nil
}

func Authorize(caller platform.Identity, input Input) error {
	return nil
}

func Same(input Input) any {
	return input
}

func Begin(ctx context.Context, env factory.Env, id string, input Input) (State, error) {
	return State{}, nil
}

func Dispatch(ctx context.Context, services app.Services, key string, state *State) error {
	return nil
}

func Poll(ctx context.Context, services app.Services, state State) (factory.PollOutcome[Result], error) {
	return factory.PollOutcome[Result]{}, nil
}

func Apply(ctx context.Context, env factory.Env, state State, result Result) error {
	return nil
}

func Discard(context.Context, factory.Env, State, Result) error { return nil }
