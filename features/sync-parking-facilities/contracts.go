// Package syncparkingfacilities keeps the city's copy of its asset registry facilities.
package syncparkingfacilities

import (
	"context"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Event is a snapshot of a parking facility from the city's asset register.
type Event struct {
	CityID     string    `json:"cityId"`
	FacilityID string    `json:"facilityId"`
	Kind       string    `json:"kind"`
	Capacity   int       `json:"capacity"`
	Active     bool      `json:"active"`
	UpdatedAt  time.Time `json:"updatedAt"`
}

func Tenant(event Event) (string, error) {
	return event.CityID, nil
}

func Stamp(event Event) (string, time.Time) {
	return event.FacilityID, event.UpdatedAt
}

func Handle(_ context.Context, env factory.Env, event Event) error {
	if (event.Kind != "curb" && event.Kind != "garage") || event.Capacity < 0 {
		return factory.ErrMalformed
	}
	_, err := env.Tx.Put("asset-registry-facilities", event.FacilityID, event, platform.Any)
	return err
}
