// Package importoccupancyfile imports hourly occupancy for a city's parking facilities.
package importoccupancyfile

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

// Event names an occupancy file in the city's import bucket.
type Event struct {
	City   string `json:"city"`
	Object string `json:"object"`
}

func Tenant(event Event) (string, error) { return event.City, nil }

func Identify(event Event) string { return event.Object }

func Handle(ctx context.Context, env factory.Env, _ Event, rows [][]string) error {
	columns := []string{"facility", "hour", "occupied"}
	if len(rows) == 0 || !slices.Equal(rows[0], columns) {
		return platform.FieldError{Field: "file", Message: "must have facility, hour and occupied columns"}
	}
	for _, row := range rows[1:] {
		if len(row) != len(columns) || row[0] == "" {
			return platform.FieldError{Field: "facility", Message: "each row must name a facility and provide three columns"}
		}
		hour, err := time.Parse(time.RFC3339, row[1])
		if err != nil {
			return platform.FieldError{Field: "hour", Message: "must be an RFC3339 timestamp"}
		}
		const decimal, occupiedBits = 10, 64
		occupied, err := strconv.ParseInt(row[2], decimal, occupiedBits)
		if err != nil || occupied < 0 {
			return platform.FieldError{Field: "occupied", Message: "must be a nonnegative integer"}
		}
		entry := tables.FacilityOccupancy{
			ID: row[0] + "/" + hour.UTC().Format(time.RFC3339Nano), Facility: row[0], Hour: hour, Occupied: occupied,
		}
		if _, err := tables.FacilityOccupancies.Put(ctx, env.Tx, entry, platform.Any); err != nil {
			return err
		}
	}
	return nil
}
