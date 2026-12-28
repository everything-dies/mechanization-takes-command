// Package callback supplies the callback contract for lifecycle tests.
package callback

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct{}

type State struct{}

type Result struct{}

type Callback = factory.StoredFile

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

func Complete(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error) {
	return Result{}, nil
}
