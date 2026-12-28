// Package event supplies the event contract for lifecycle tests.
package event

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct{}

type State struct{}

type Result struct{}

type Event struct{}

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

func Correlate(event Event) string {
	return ""
}

func Complete(ctx context.Context, env factory.Env, state State, event Event) (Result, error) {
	return Result{}, nil
}
