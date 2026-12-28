// Package sweep supplies the sweep contract for lifecycle tests.
package sweep

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/store"
)

type Item = tables.PricePilot

func Select(tick factory.Tick) store.Filter[Item] {
	return store.Filter[Item]{}
}

func Reconcile(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error {
	return nil
}
