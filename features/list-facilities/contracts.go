// Package listfacilities lists a city's parking facilities.
package listfacilities

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input selects parking facilities by zone, kind and name.
type Input struct {
	Zone string `json:"-" query:"zone"`
	Kind string `json:"-" query:"kind"`
	Name string `json:"-" query:"name"`
}

// Row is a parking facility.
type Row = tables.Facility

// Output holds the facility fields shown to the caller.
type Output struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Kind string `json:"kind"`
	Zone string `json:"zone"`
}

// Validate checks the requested facility kind.
func Validate(input Input) error {
	switch input.Kind {
	case "", "curb", "garage":
		return nil
	default:
		return platform.FieldError{Field: "kind", Message: "must be curb or garage"}
	}
}

// Authorize relies on the city's read grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Filter selects facilities matching the supplied search terms.
func Filter(_ platform.Identity, input Input) store.Filter[Row] {
	columns := tables.Facilities.C
	var predicates []store.Filter[Row]
	if input.Zone != "" {
		predicates = append(predicates, columns.ZoneID.Is(input.Zone))
	}
	if input.Kind != "" {
		predicates = append(predicates, columns.Kind.Is(input.Kind))
	}
	if input.Name != "" {
		predicates = append(predicates, columns.Name.Has(input.Name))
	}
	return store.All(predicates...)
}

// Show returns the public details of one facility.
func Show(row Row) Output {
	return Output{ID: row.ID, Name: row.Name, Kind: row.Kind, Zone: row.ZoneID}
}
