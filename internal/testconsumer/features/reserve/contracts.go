// Package reserve supplies the reserve contract for lifecycle tests.
package reserve

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct{}

type State struct{}

type Output struct{}

func Validate(input Input) error {
	return nil
}

func Authorize(caller platform.Identity, input Input) error {
	return nil
}

func Same(input Input) any {
	return input
}

func Begin(caller platform.Identity, input Input) State {
	return State{}
}

func StepReserve(ctx context.Context, services app.Services, key string, state *State) error {
	return nil
}

func UndoReserve(ctx context.Context, services app.Services, key string, state State) error {
	return nil
}

func Finish(ctx context.Context, env factory.Env, id string, state State) (Output, error) {
	return Output{}, nil
}
