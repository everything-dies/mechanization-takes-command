// Package read supplies the read contract for lifecycle tests.
package read

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct{}

type Output struct{}

type Resource = tables.Tariff

func Validate(input Input) error {
	return nil
}

func Authorize(caller platform.Identity, resource Resource, input Input) error {
	return nil
}

func Steps(ctx context.Context, env factory.Env, resource Resource, input Input) (Output, error) {
	return Output{}, nil
}
