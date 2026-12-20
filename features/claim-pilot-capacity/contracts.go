// Package claimpilotcapacity reserves a place for a facility in a price pilot.
package claimpilotcapacity

import (
	"context"
	"slices"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input identifies the facility claiming a place in the pilot.
type Input struct {
	PilotID    string `json:"-" path:"id"`
	FacilityID string `json:"facilityId"`
}

// Resource describes the pilot's capacity and enrolled facilities.
type Resource struct {
	Capacity   int      `json:"capacity"`
	Facilities []string `json:"facilities"`
}

// Output confirms which facility claimed a place.
type Output struct {
	FacilityID string `json:"facilityId"`
}

// Validate requires a facility.
func Validate(input Input) error {
	if input.FacilityID == "" {
		return platform.FieldError{Field: "facilityId", Message: "is required"}
	}
	return nil
}

// Authorize relies on the city's write grant.
func Authorize(_ platform.Identity, _ Resource, _ Input) error { return nil }

// Claim adds one facility while holding the pilot's lock.
func Claim(_ context.Context, _ factory.Env, pilot Resource, input Input) (Resource, Output, error) {
	if len(pilot.Facilities) >= pilot.Capacity || slices.Contains(pilot.Facilities, input.FacilityID) {
		return pilot, Output{}, factory.Conflict("this facility cannot claim a place in the pilot")
	}
	pilot.Facilities = append(pilot.Facilities, input.FacilityID)
	return pilot, Output{FacilityID: input.FacilityID}, nil
}

// Audit identifies the change committed by this feature.
func Audit(input Input, _ Output) factory.Change {
	return factory.Change{Subject: "price_pilots/" + input.PilotID, Detail: map[string]any{"facilityId": input.FacilityID}}
}
