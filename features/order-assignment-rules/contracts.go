// Package orderassignmentrules sets the priority of a city's tariff assignment rules.
package orderassignmentrules

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input gives all rule identifiers in their requested order.
type Input struct {
	Order []string `json:"order"`
}

// Output reports how many rules were ordered.
type Output struct {
	Rules int `json:"rules"`
}

// Validate checks that rule identifiers are present and unique.
func Validate(input Input) error {
	if input.Order == nil {
		return platform.FieldError{Field: "order", Message: "is required"}
	}
	seen := make(map[string]bool, len(input.Order))
	for _, identifier := range input.Order {
		if identifier == "" || seen[identifier] {
			return platform.FieldError{Field: "order", Message: "requires distinct, nonempty rule identifiers"}
		}
		seen[identifier] = true
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Steps writes every rule at the position specified by the request.
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) {
	rules := tables.AssignmentRules
	current, err := rules.Find(ctx, env.Tx, store.All[tables.AssignmentRule]())
	if err != nil {
		return Output{}, err
	}
	positions := make(map[string]int64, len(input.Order))
	for index, identifier := range input.Order {
		positions[identifier] = int64(index + 1)
	}
	if len(positions) != len(current) {
		return Output{}, factory.Conflict("the list of rules changed; read it again")
	}
	for _, rule := range current {
		position, exists := positions[rule.ID]
		if !exists {
			return Output{}, factory.Conflict("the list of rules changed; read it again")
		}
		rule.Position = position
		if _, err := rules.Put(ctx, env.Tx, rule, rule.Version); err != nil {
			return Output{}, err
		}
	}
	return Output{Rules: len(current)}, nil
}

// Audit identifies the change committed by this feature.
func Audit(_ Input, output Output) factory.Change {
	return factory.Change{Subject: "assignment_rules", Detail: map[string]any{"rules": output.Rules}}
}
