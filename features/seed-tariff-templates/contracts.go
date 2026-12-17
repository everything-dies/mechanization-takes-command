// Package seedtarifftemplates holds the startup tariff-template task.
package seedtarifftemplates

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
)

// Run is the idempotent per-city startup task.
func Run(_ context.Context, _ factory.Env, _ factory.Tick) error { return nil }
