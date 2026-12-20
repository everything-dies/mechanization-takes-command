// Package seedtarifftemplates holds the startup tariff-template task.
package seedtarifftemplates

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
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
