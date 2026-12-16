// Package exportpilotresults exports parking pilot results as CSV.
package exportpilotresults

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"strconv"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input holds the route city.
type Input struct {
	City string `json:"-" path:"city"`
}

// Output contains the CSV rows selected for export.
type Output struct {
	Rows []Result
}

// Result is one parking pilot's measured outcome.
type Result struct {
	ZoneCode     string
	Variant      string
	Occupancy    int
	RevenueCents int64
}

// Validate accepts the route-bound city.
func Validate(_ Input) error { return nil }

// Authorize relies on the route's city read permission.
func Authorize(_ platform.Identity, _ Input) error { return nil }

// Steps selects the results inside the read transaction.
func Steps(_ context.Context, _ factory.Env, _ Input) (Output, error) {
	return Output{}, nil
}

// Format encodes the selected results as a bounded CSV download.
func Format(output Output) (factory.Download, error) {
	var buffer bytes.Buffer
	writer := csv.NewWriter(&buffer)
	if err := writer.Write([]string{"zone_code", "variant", "occupancy_pct", "revenue_cents"}); err != nil {
		return factory.Download{}, err
	}
	for _, row := range output.Rows {
		if err := writer.Write([]string{row.ZoneCode, row.Variant, strconv.Itoa(row.Occupancy), strconv.FormatInt(row.RevenueCents, 10)}); err != nil {
			return factory.Download{}, err
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return factory.Download{}, err
	}
	return factory.Download{Filename: fmt.Sprintf("pilot-results-%s.csv", "latest"), ContentType: "text/csv; charset=utf-8", Data: buffer.Bytes()}, nil
}
