// Package rollbackcitytariffs restores a saved revision of a city's tariffs.
package rollbackcitytariffs

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input identifies a saved tariff revision in the caller's city.
type Input struct {
	Revision string `json:"revision"`
}

// Validate requires a revision identifier.
func Validate(input Input) error {
	if strings.TrimSpace(input.Revision) == "" {
		return platform.FieldError{Field: "revision", Message: "is required"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(platform.Identity, Input) error { return nil }

// Same ties the idempotency key to the requested revision.
func Same(input Input) any { return input.Revision }

// Process restores the tariff records in the saved revision.
func Process(ctx context.Context, env factory.Env, input Input) error {
	var tariffs []tables.Tariff
	if _, err := env.Tx.Get("tariff-revisions", input.Revision, &tariffs); err != nil {
		return err
	}
	if len(tariffs) == 0 {
		return platform.ErrRejected
	}
	for _, tariff := range tariffs {
		if _, err := tables.Tariffs.Put(ctx, env.Tx, tariff, platform.Any); err != nil {
			return err
		}
	}
	return env.Publish("tariff-rollback", map[string]string{"revision": input.Revision, "operation": factory.OperationID(ctx)})
}

// Output is empty because the background work returns only an error.
type Output = struct{}

// Audit identifies the change committed by this feature.
func Audit(input Input, _ Output) factory.Change {
	return factory.Change{Subject: "tariff-revisions/" + input.Revision}
}
