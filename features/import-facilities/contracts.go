// Package importfacilities imports a parking facility from the city's asset registry.
package importfacilities

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input describes a facility in a known parking zone.
type Input struct {
	ID   string `json:"id"`
	Zone string `json:"zone"`
	Name string `json:"name"`
	Kind string `json:"kind"`
}

// Validate checks the facility's identifiers, name and type.
func Validate(input Input) error {
	switch {
	case input.ID == "":
		return platform.FieldError{Field: "id", Message: "is required"}
	case input.Zone == "":
		return platform.FieldError{Field: "zone", Message: "is required"}
	case input.Name == "":
		return platform.FieldError{Field: "name", Message: "is required"}
	case input.Kind != "curb" && input.Kind != "garage":
		return platform.FieldError{Field: "kind", Message: "must be curb or garage"}
	default:
		return nil
	}
}

// Authorize relies on the registry importer role and the city's write grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Process stores the accepted facility in the city's parking inventory.
func Process(ctx context.Context, env factory.Env, input Input) error {
	facility := tables.Facility{ID: input.ID, ZoneID: input.Zone, Name: input.Name, Kind: input.Kind}
	facility.UpdatedAt.Time, facility.UpdatedAt.Valid = env.Clock.Now(), true
	_, err := tables.Facilities.Put(ctx, env.Tx, facility, platform.Any)
	return err
}

// Output is empty because the background work returns only an error.
type Output = struct{}

// Audit identifies the change committed by this feature.
func Audit(input Input, _ Output) factory.Change {
	return factory.Change{Subject: "facilities/" + input.ID}
}
