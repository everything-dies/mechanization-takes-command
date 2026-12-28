// Package poll supplies the poll contract for lifecycle tests.
package poll

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/store"
)

type Item = tables.DriverGroup

type Observation struct{}

func Select(tick factory.Tick) store.Filter[Item] {
	return store.Filter[Item]{}
}

func Observe(ctx context.Context, services app.Services, item Item, tick factory.Tick) (Observation, error) {
	return Observation{}, nil
}

func Reconcile(ctx context.Context, env factory.Env, item Item, observation Observation, tick factory.Tick) error {
	return nil
}
