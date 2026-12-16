// Package tables provides generated handles for service relations.
package tables

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/jackc/pgx/v5/pgtype"
)

type assignmentRulesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// FacilityID filters and sorts by facility_id.
	FacilityID store.Text
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text
	// Position filters and sorts by position.
	Position store.Column[int64]
}

// AssignmentRules is the typed handle for the assignment_rules table.
var AssignmentRules = store.NewTable[AssignmentRule](relational.Key(), "assignment_rules", true, assignmentRulesColumns{
	Tenant:     store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:         store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:    store.NewColumn[int64](relational.Key(), "version"),
	FacilityID: store.Text{Column: store.NewColumn[string](relational.Key(), "facility_id")},
	TariffID:   store.Text{Column: store.NewColumn[string](relational.Key(), "tariff_id")},
	Position:   store.NewColumn[int64](relational.Key(), "position"),
})

type dailyCoverageColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// FacilityID filters and sorts by facility_id.
	FacilityID store.Text
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text
	// Day filters and sorts by day.
	Day store.Column[pgtype.Date]
}

// DailyCoverage is the typed handle for the daily_coverage table.
var DailyCoverage = store.NewTable[DailyCoverageRow](relational.Key(), "daily_coverage", true, dailyCoverageColumns{
	Tenant:     store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:         store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:    store.NewColumn[int64](relational.Key(), "version"),
	FacilityID: store.Text{Column: store.NewColumn[string](relational.Key(), "facility_id")},
	TariffID:   store.Text{Column: store.NewColumn[string](relational.Key(), "tariff_id")},
	Day:        store.NewColumn[pgtype.Date](relational.Key(), "day"),
})

type facilitiesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// ZoneID filters and sorts by zone_id.
	ZoneID store.Text
	// Name filters and sorts by name.
	Name store.Text
	// Kind filters and sorts by kind.
	Kind store.Text
	// UpdatedAt filters and sorts by updated_at.
	UpdatedAt store.Column[pgtype.Timestamptz]
}

// Facilities is the typed handle for the facilities table.
var Facilities = store.NewTable[Facility](relational.Key(), "facilities", true, facilitiesColumns{
	Tenant:    store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:        store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:   store.NewColumn[int64](relational.Key(), "version"),
	ZoneID:    store.Text{Column: store.NewColumn[string](relational.Key(), "zone_id")},
	Name:      store.Text{Column: store.NewColumn[string](relational.Key(), "name")},
	Kind:      store.Text{Column: store.NewColumn[string](relational.Key(), "kind")},
	UpdatedAt: store.NewColumn[pgtype.Timestamptz](relational.Key(), "updated_at"),
})

type rateBandsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text
	// StartsAt filters and sorts by starts_at.
	StartsAt store.Column[pgtype.Time]
	// EndsAt filters and sorts by ends_at.
	EndsAt store.Column[pgtype.Time]
	// Hourly filters and sorts by hourly.
	Hourly store.Column[int64]
}

// RateBands is the typed handle for the rate_bands table.
var RateBands = store.NewTable[RateBand](relational.Key(), "rate_bands", true, rateBandsColumns{
	Tenant:   store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:       store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:  store.NewColumn[int64](relational.Key(), "version"),
	TariffID: store.Text{Column: store.NewColumn[string](relational.Key(), "tariff_id")},
	StartsAt: store.NewColumn[pgtype.Time](relational.Key(), "starts_at"),
	EndsAt:   store.NewColumn[pgtype.Time](relational.Key(), "ends_at"),
	Hourly:   store.NewColumn[int64](relational.Key(), "hourly"),
})

type tariffsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// Name filters and sorts by name.
	Name store.Text
	// Status filters and sorts by status.
	Status store.Text
	// DailyCap filters and sorts by daily_cap.
	DailyCap store.Column[pgtype.Int8]
	// UpdatedAt filters and sorts by updated_at.
	UpdatedAt store.Column[pgtype.Timestamptz]
}

// Tariffs is the typed handle for the tariffs table.
var Tariffs = store.NewTable[Tariff](relational.Key(), "tariffs", true, tariffsColumns{
	Tenant:    store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:        store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:   store.NewColumn[int64](relational.Key(), "version"),
	Name:      store.Text{Column: store.NewColumn[string](relational.Key(), "name")},
	Status:    store.Text{Column: store.NewColumn[string](relational.Key(), "status")},
	DailyCap:  store.NewColumn[pgtype.Int8](relational.Key(), "daily_cap"),
	UpdatedAt: store.NewColumn[pgtype.Timestamptz](relational.Key(), "updated_at"),
})

type zonesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text
	// ID filters and sorts by id.
	ID store.Text
	// Version filters and sorts by version.
	Version store.Column[int64]
	// Name filters and sorts by name.
	Name store.Text
	// Boundary filters and sorts by boundary.
	Boundary store.Column[platform.Area]
}

// Zones is the typed handle for the zones table.
var Zones = store.NewTable[Zone](relational.Key(), "zones", true, zonesColumns{
	Tenant:   store.Text{Column: store.NewColumn[string](relational.Key(), "tenant")},
	ID:       store.Text{Column: store.NewColumn[string](relational.Key(), "id")},
	Version:  store.NewColumn[int64](relational.Key(), "version"),
	Name:     store.Text{Column: store.NewColumn[string](relational.Key(), "name")},
	Boundary: store.NewColumn[platform.Area](relational.Key(), "boundary"),
})
