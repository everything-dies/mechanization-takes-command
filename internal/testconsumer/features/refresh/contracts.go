// Package refresh supplies the refresh contract for lifecycle tests.
package refresh

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
)

type Observation struct{}

func Fetch(ctx context.Context, services app.Services, tick factory.Tick, page factory.PageRequest) (factory.Page[Observation], error) {
	return factory.Page[Observation]{}, nil
}

func Reconcile(ctx context.Context, env factory.Env, observation Observation, tick factory.Tick) error {
	return nil
}
