// Package seedtarifftemplates holds the startup tariff-template task.
package seedtarifftemplates

import (
	"context"
	"errors"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
)

// Run is the idempotent per-city startup task.
func Run(ctx context.Context, env factory.Env, tick factory.Tick) error {
	_, err := tables.Tariffs.Get(ctx, env.Tx, "standard-template")
	if err == nil {
		return nil
	}
	if !errors.Is(err, platform.ErrNotFound) {
		return err
	}
	_, err = tables.Tariffs.Put(ctx, env.Tx, tables.NewTariffTemplate("standard-template", "Standard parking", tick.StartedAt), platform.Absent)
	return err
}

// Audit identifies the change committed by this feature.
func Audit(_ factory.Tick) factory.Change {
	return factory.Change{Subject: "tariffs/standard-template"}
}
