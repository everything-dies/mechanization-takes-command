// Package zoneofposition finds a parking zone for a WGS 84 position.
package zoneofposition

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input identifies a position by longitude and latitude in degrees.
type Input struct {
	// Lon is longitude in degrees.
	Lon *float64 `json:"lon"`
	// Lat is latitude in degrees.
	Lat *float64 `json:"lat"`
}

// Output identifies the zone that covers the position.
type Output struct {
	// Zone is the ID of the covering zone.
	Zone string `json:"zone"`
}

// Validate requires both WGS 84 coordinates.
func Validate(input Input) error {
	if input.Lon == nil || input.Lat == nil || !(platform.Point{Lon: *input.Lon, Lat: *input.Lat}).Valid() {
		return platform.FieldError{Field: "position", Message: "must give WGS 84 longitude and latitude"}
	}
	return nil
}

// Authorize relies on the city's read grant.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Steps returns the first matching zone in ID order.
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) {
	zones := tables.Zones
	point := platform.Point{Lon: *input.Lon, Lat: *input.Lat}
	var output Output
	err := zones.Each(ctx, env.Tx, zones.C.Boundary.Covers(point), func(zone tables.Zone) bool {
		output.Zone = zone.ID
		return false
	})
	if err != nil {
		return Output{}, err
	}
	if output.Zone == "" {
		return Output{}, factory.NotFound("no zone covers this position")
	}
	return output, nil
}
