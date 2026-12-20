// Package refreshtariffsummary maintains the city's tariff summary.
package refreshtariffsummary

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Run updates the city's active tariff count when it changes.
func Run(ctx context.Context, env factory.Env, _ factory.Tick) error {
	active, err := tables.Tariffs.Count(ctx, env.Tx, tables.Tariffs.C.Status.Is("active"))
	if err != nil {
		return err
	}
	var previous int64
	version, err := env.Tx.Get("tariff-summary", "active", &previous)
	switch {
	case errors.Is(err, platform.ErrNotFound):
		version = platform.Absent
	case err != nil:
		return err
	case previous == active:
		return nil
	}
	_, err = env.Tx.Put("tariff-summary", "active", active, version)
	return err
}

// Audit identifies the change committed by this feature.
func Audit(_ factory.Tick) factory.Change {
	return factory.Change{Subject: "tariff-summary/active"}
}
