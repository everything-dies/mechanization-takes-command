// Package importzones imports GeoJSON parking zones into a city's inventory.
package importzones

import (
	"context"
	"encoding/json"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Input contains the route city and the zones decoded from GeoJSON.
type Input struct {
	City  string `json:"-" path:"city"`
	Zones []zone `json:"zones"`
}

type zone struct {
	Code     string          `json:"code"`
	Name     string          `json:"name"`
	Geometry json.RawMessage `json:"geometry"`
}

// Output reports the imported zone count.
type Output struct {
	Imported int `json:"imported"`
}

// Parse converts an uploaded GeoJSON FeatureCollection into parking zones.
func Parse(file factory.File, input *Input) error {
	var collection struct {
		Type     string `json:"type"`
		Features []struct {
			Type       string `json:"type"`
			Properties struct {
				Code string `json:"code"`
				Name string `json:"name"`
			} `json:"properties"`
			Geometry json.RawMessage `json:"geometry"`
		} `json:"features"`
	}
	if err := json.Unmarshal(file.Data, &collection); err != nil || collection.Type != "FeatureCollection" {
		return platform.FieldError{Field: "file", Message: "is not a GeoJSON FeatureCollection"}
	}
	input.Zones = make([]zone, 0, len(collection.Features))
	for _, feature := range collection.Features {
		if feature.Type != "Feature" {
			return platform.FieldError{Field: "file", Message: "contains an invalid feature"}
		}
		if _, err := platform.NewArea(feature.Geometry); err != nil {
			return platform.FieldError{Field: "file", Message: "every feature must have a valid area"}
		}
		input.Zones = append(input.Zones, zone{Code: feature.Properties.Code, Name: feature.Properties.Name, Geometry: feature.Geometry})
	}
	return nil
}

// Validate checks each decoded parking zone.
func Validate(input Input) error {
	if len(input.Zones) == 0 {
		return platform.FieldError{Field: "file", Message: "must contain at least one zone"}
	}
	for _, zone := range input.Zones {
		if zone.Code == "" || zone.Name == "" {
			return platform.FieldError{Field: "zones", Message: "each zone needs a code and name"}
		}
	}
	return nil
}

// Authorize relies on the route's city write permission.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Steps stores every parsed zone atomically.
func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) {
	for _, zone := range input.Zones {
		area, err := platform.NewArea(zone.Geometry)
		if err != nil {
			return Output{}, err
		}
		row := tables.Zone{ID: env.NewID(), Name: zone.Name, Boundary: area}
		if _, err := tables.Zones.Put(ctx, env.Tx, row, platform.Absent); err != nil {
			return Output{}, err
		}
	}
	return Output{Imported: len(input.Zones)}, nil
}

// Audit identifies the change committed by this feature.
func Audit(_ Input, output Output) factory.Change {
	return factory.Change{Subject: "zones", Detail: map[string]any{"imported": output.Imported}}
}
