// Package receivezonesearchtime records forecasts of parking search times.
package receivezonesearchtime

import (
	"context"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type Event struct {
	CityID      string    `json:"cityId"`
	ZoneID      string    `json:"zoneId"`
	ExpectedSec int       `json:"expectedSec"`
	GeneratedAt time.Time `json:"generatedAt"`
}

func Tenant(event Event) (string, error) {
	return event.CityID, nil
}

func Identify(event Event) string {
	return event.ZoneID + "/" + event.GeneratedAt.UTC().Format(time.RFC3339Nano)
}

func Handle(_ context.Context, env factory.Env, event Event) error {
	if event.ZoneID == "" || event.ExpectedSec < 0 || event.GeneratedAt.IsZero() {
		return factory.ErrMalformed
	}
	_, err := env.Tx.Put("zone-search-time-forecasts", Identify(event), event, platform.Absent)
	return err
}
