// Package resendloyaltyrules resends a city's loyalty-rule deliveries.
package resendloyaltyrules

import (
	"context"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input identifies the original deliveries and the operator's reason for resending them.
type Input struct {
	DeliveryIDs []string `json:"deliveryIds"`
	Reason      string   `json:"reason"`
}

// Output is empty because a process returns only its error.
type Output = struct{}

// Validate requires at least one delivery and an audit reason.
func Validate(input Input) error {
	if len(input.DeliveryIDs) == 0 {
		return platform.FieldError{Field: "deliveryIds", Message: "at least one delivery is required"}
	}
	if strings.TrimSpace(input.Reason) == "" {
		return platform.FieldError{Field: "reason", Message: "is required"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(platform.Identity, Input) error { return nil }

// Same ties the idempotency key to the requested deliveries and reason.
func Same(input Input) any { return input }

// Process stages the requested resends.
func Process(_ context.Context, env factory.Env, input Input) error {
	return env.Replay(input.DeliveryIDs)
}

// Audit supplies the operator's reason for each delivery's replay record.
func Audit(input Input, _ Output) factory.Change {
	return factory.Change{Detail: map[string]any{"reason": strings.TrimSpace(input.Reason)}}
}
