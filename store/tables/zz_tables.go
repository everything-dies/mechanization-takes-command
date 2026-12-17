// Package tables provides generated handles for service relations.
package tables

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/internal/sqlc"
	"github.com/jackc/pgx/v5/pgtype"
)

// AssignmentRule is the generated database row model.
type AssignmentRule = sqlc.AssignmentRule

// DailyCoverageRow is the generated database row model.
type DailyCoverageRow = sqlc.DailyCoverageRow

// Document is the generated database row model.
type Document = sqlc.Document

// Facility is the generated database row model.
type Facility = sqlc.Facility

// OutboxMessage is the generated database row model.
type OutboxMessage = sqlc.OutboxMessage

// RateBand is the generated database row model.
type RateBand = sqlc.RateBand

// ReplaceGuard is the generated database row model.
type ReplaceGuard = sqlc.ReplaceGuard

// ScheduleStateRow is the generated database row model.
type ScheduleStateRow = sqlc.ScheduleStateRow

// ServiceSetting is the generated database row model.
type ServiceSetting = sqlc.ServiceSetting

// Tariff is the generated database row model.
type Tariff = sqlc.Tariff

// Tenant is the generated database row model.
type Tenant = sqlc.Tenant

// Zone is the generated database row model.
type Zone = sqlc.Zone

// ZoneCount is the generated database row model.
type ZoneCount = sqlc.ZoneCount

type assignmentRulesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[AssignmentRule]
	// ID filters and sorts by id.
	ID store.Text[AssignmentRule]
	// Version filters and sorts by version.
	Version store.Column[int64, AssignmentRule]
	// FacilityID filters and sorts by facility_id.
	FacilityID store.Text[AssignmentRule]
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text[AssignmentRule]
	// Position filters and sorts by position.
	Position store.Column[int64, AssignmentRule]
}

// AssignmentRules is the typed handle for the assignment_rules table.
var AssignmentRules = store.NewTable[AssignmentRule](relational.Key(), "assignment_rules", true, assignmentRulesColumns{
	Tenant:     store.Text[AssignmentRule]{Column: store.NewColumn[string, AssignmentRule](relational.Key(), "tenant")},
	ID:         store.Text[AssignmentRule]{Column: store.NewColumn[string, AssignmentRule](relational.Key(), "id")},
	Version:    store.NewColumn[int64, AssignmentRule](relational.Key(), "version"),
	FacilityID: store.Text[AssignmentRule]{Column: store.NewColumn[string, AssignmentRule](relational.Key(), "facility_id")},
	TariffID:   store.Text[AssignmentRule]{Column: store.NewColumn[string, AssignmentRule](relational.Key(), "tariff_id")},
	Position:   store.NewColumn[int64, AssignmentRule](relational.Key(), "position"),
})

type dailyCoverageColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[DailyCoverageRow]
	// ID filters and sorts by id.
	ID store.Text[DailyCoverageRow]
	// Version filters and sorts by version.
	Version store.Column[int64, DailyCoverageRow]
	// FacilityID filters and sorts by facility_id.
	FacilityID store.Text[DailyCoverageRow]
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text[DailyCoverageRow]
	// Day filters and sorts by day.
	Day store.Column[pgtype.Date, DailyCoverageRow]
}

// DailyCoverage is the typed handle for the daily_coverage table.
var DailyCoverage = store.NewTable[DailyCoverageRow](relational.Key(), "daily_coverage", true, dailyCoverageColumns{
	Tenant:     store.Text[DailyCoverageRow]{Column: store.NewColumn[string, DailyCoverageRow](relational.Key(), "tenant")},
	ID:         store.Text[DailyCoverageRow]{Column: store.NewColumn[string, DailyCoverageRow](relational.Key(), "id")},
	Version:    store.NewColumn[int64, DailyCoverageRow](relational.Key(), "version"),
	FacilityID: store.Text[DailyCoverageRow]{Column: store.NewColumn[string, DailyCoverageRow](relational.Key(), "facility_id")},
	TariffID:   store.Text[DailyCoverageRow]{Column: store.NewColumn[string, DailyCoverageRow](relational.Key(), "tariff_id")},
	Day:        store.NewColumn[pgtype.Date, DailyCoverageRow](relational.Key(), "day"),
})

type facilitiesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[Facility]
	// ID filters and sorts by id.
	ID store.Text[Facility]
	// Version filters and sorts by version.
	Version store.Column[int64, Facility]
	// ZoneID filters and sorts by zone_id.
	ZoneID store.Text[Facility]
	// Name filters and sorts by name.
	Name store.Text[Facility]
	// Kind filters and sorts by kind.
	Kind store.Text[Facility]
	// UpdatedAt filters and sorts by updated_at.
	UpdatedAt store.Column[pgtype.Timestamptz, Facility]
}

// Facilities is the typed handle for the facilities table.
var Facilities = store.NewTable[Facility](relational.Key(), "facilities", true, facilitiesColumns{
	Tenant:    store.Text[Facility]{Column: store.NewColumn[string, Facility](relational.Key(), "tenant")},
	ID:        store.Text[Facility]{Column: store.NewColumn[string, Facility](relational.Key(), "id")},
	Version:   store.NewColumn[int64, Facility](relational.Key(), "version"),
	ZoneID:    store.Text[Facility]{Column: store.NewColumn[string, Facility](relational.Key(), "zone_id")},
	Name:      store.Text[Facility]{Column: store.NewColumn[string, Facility](relational.Key(), "name")},
	Kind:      store.Text[Facility]{Column: store.NewColumn[string, Facility](relational.Key(), "kind")},
	UpdatedAt: store.NewColumn[pgtype.Timestamptz, Facility](relational.Key(), "updated_at"),
})

type rateBandsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[RateBand]
	// ID filters and sorts by id.
	ID store.Text[RateBand]
	// Version filters and sorts by version.
	Version store.Column[int64, RateBand]
	// TariffID filters and sorts by tariff_id.
	TariffID store.Text[RateBand]
	// StartsAt filters and sorts by starts_at.
	StartsAt store.Column[pgtype.Time, RateBand]
	// EndsAt filters and sorts by ends_at.
	EndsAt store.Column[pgtype.Time, RateBand]
	// Hourly filters and sorts by hourly.
	Hourly store.Column[int64, RateBand]
}

// RateBands is the typed handle for the rate_bands table.
var RateBands = store.NewTable[RateBand](relational.Key(), "rate_bands", true, rateBandsColumns{
	Tenant:   store.Text[RateBand]{Column: store.NewColumn[string, RateBand](relational.Key(), "tenant")},
	ID:       store.Text[RateBand]{Column: store.NewColumn[string, RateBand](relational.Key(), "id")},
	Version:  store.NewColumn[int64, RateBand](relational.Key(), "version"),
	TariffID: store.Text[RateBand]{Column: store.NewColumn[string, RateBand](relational.Key(), "tariff_id")},
	StartsAt: store.NewColumn[pgtype.Time, RateBand](relational.Key(), "starts_at"),
	EndsAt:   store.NewColumn[pgtype.Time, RateBand](relational.Key(), "ends_at"),
	Hourly:   store.NewColumn[int64, RateBand](relational.Key(), "hourly"),
})

type scheduleStateColumns struct {
	// Region filters and sorts by region.
	Region store.Text[ScheduleStateRow]
	// Tenant filters and sorts by tenant.
	Tenant store.Text[ScheduleStateRow]
	// ID filters and sorts by id.
	ID store.Text[ScheduleStateRow]
	// Version filters and sorts by version.
	Version store.Column[int64, ScheduleStateRow]
	// TenantScope filters and sorts by tenant_scope.
	TenantScope store.Text[ScheduleStateRow]
	// JobName filters and sorts by job_name.
	JobName store.Text[ScheduleStateRow]
	// LastScheduledAt filters and sorts by last_scheduled_at.
	LastScheduledAt store.Column[pgtype.Timestamptz, ScheduleStateRow]
	// OwnerToken filters and sorts by owner_token.
	OwnerToken store.Column[int64, ScheduleStateRow]
	// AcquiredAt filters and sorts by acquired_at.
	AcquiredAt store.Column[pgtype.Timestamptz, ScheduleStateRow]
	// MinUntil filters and sorts by min_until.
	MinUntil store.Column[pgtype.Timestamptz, ScheduleStateRow]
	// LockedUntil filters and sorts by locked_until.
	LockedUntil store.Column[pgtype.Timestamptz, ScheduleStateRow]
	// LastOutcome filters and sorts by last_outcome.
	LastOutcome store.Text[ScheduleStateRow]
	// TicksTotal filters and sorts by ticks_total.
	TicksTotal store.Column[int64, ScheduleStateRow]
	// StartedTotal filters and sorts by started_total.
	StartedTotal store.Column[int64, ScheduleStateRow]
	// BusyTotal filters and sorts by busy_total.
	BusyTotal store.Column[int64, ScheduleStateRow]
}

// ScheduleState is the typed handle for the schedule_state table.
var ScheduleState = store.NewTable[ScheduleStateRow](relational.Key(), "schedule_state", true, scheduleStateColumns{
	Region:          store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "region")},
	Tenant:          store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "tenant")},
	ID:              store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "id")},
	Version:         store.NewColumn[int64, ScheduleStateRow](relational.Key(), "version"),
	TenantScope:     store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "tenant_scope")},
	JobName:         store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "job_name")},
	LastScheduledAt: store.NewColumn[pgtype.Timestamptz, ScheduleStateRow](relational.Key(), "last_scheduled_at"),
	OwnerToken:      store.NewColumn[int64, ScheduleStateRow](relational.Key(), "owner_token"),
	AcquiredAt:      store.NewColumn[pgtype.Timestamptz, ScheduleStateRow](relational.Key(), "acquired_at"),
	MinUntil:        store.NewColumn[pgtype.Timestamptz, ScheduleStateRow](relational.Key(), "min_until"),
	LockedUntil:     store.NewColumn[pgtype.Timestamptz, ScheduleStateRow](relational.Key(), "locked_until"),
	LastOutcome:     store.Text[ScheduleStateRow]{Column: store.NewColumn[string, ScheduleStateRow](relational.Key(), "last_outcome")},
	TicksTotal:      store.NewColumn[int64, ScheduleStateRow](relational.Key(), "ticks_total"),
	StartedTotal:    store.NewColumn[int64, ScheduleStateRow](relational.Key(), "started_total"),
	BusyTotal:       store.NewColumn[int64, ScheduleStateRow](relational.Key(), "busy_total"),
})

type serviceSettingsColumns struct {
	// ID filters and sorts by id.
	ID store.Text[ServiceSetting]
	// Version filters and sorts by version.
	Version store.Column[int64, ServiceSetting]
	// Value filters and sorts by value.
	Value store.Column[int32, ServiceSetting]
}

// ServiceSettings is the typed handle for the service_settings table.
var ServiceSettings = store.NewTable[ServiceSetting](relational.Key(), "service_settings", false, serviceSettingsColumns{
	ID:      store.Text[ServiceSetting]{Column: store.NewColumn[string, ServiceSetting](relational.Key(), "id")},
	Version: store.NewColumn[int64, ServiceSetting](relational.Key(), "version"),
	Value:   store.NewColumn[int32, ServiceSetting](relational.Key(), "value"),
})

type tariffsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[Tariff]
	// ID filters and sorts by id.
	ID store.Text[Tariff]
	// Version filters and sorts by version.
	Version store.Column[int64, Tariff]
	// Name filters and sorts by name.
	Name store.Text[Tariff]
	// Status filters and sorts by status.
	Status store.Text[Tariff]
	// DailyCap filters and sorts by daily_cap.
	DailyCap store.Column[pgtype.Int8, Tariff]
	// UpdatedAt filters and sorts by updated_at.
	UpdatedAt store.Column[pgtype.Timestamptz, Tariff]
	// EventSurcharge filters and sorts by event_surcharge.
	EventSurcharge store.Column[int64, Tariff]
}

// Tariffs is the typed handle for the tariffs table.
var Tariffs = store.NewTable[Tariff](relational.Key(), "tariffs", true, tariffsColumns{
	Tenant:         store.Text[Tariff]{Column: store.NewColumn[string, Tariff](relational.Key(), "tenant")},
	ID:             store.Text[Tariff]{Column: store.NewColumn[string, Tariff](relational.Key(), "id")},
	Version:        store.NewColumn[int64, Tariff](relational.Key(), "version"),
	Name:           store.Text[Tariff]{Column: store.NewColumn[string, Tariff](relational.Key(), "name")},
	Status:         store.Text[Tariff]{Column: store.NewColumn[string, Tariff](relational.Key(), "status")},
	DailyCap:       store.NewColumn[pgtype.Int8, Tariff](relational.Key(), "daily_cap"),
	UpdatedAt:      store.NewColumn[pgtype.Timestamptz, Tariff](relational.Key(), "updated_at"),
	EventSurcharge: store.NewColumn[int64, Tariff](relational.Key(), "event_surcharge"),
})

type zoneCountsColumns struct {
	// ID filters and sorts by id.
	ID store.Text[ZoneCount]
	// Version filters and sorts by version.
	Version store.Column[int64, ZoneCount]
	// ZoneCount filters and sorts by zone_count.
	ZoneCount store.Column[int32, ZoneCount]
}

// ZoneCounts is the typed handle for the zone_counts table.
var ZoneCounts = store.NewTable[ZoneCount](relational.Key(), "zone_counts", false, zoneCountsColumns{
	ID:        store.Text[ZoneCount]{Column: store.NewColumn[string, ZoneCount](relational.Key(), "id")},
	Version:   store.NewColumn[int64, ZoneCount](relational.Key(), "version"),
	ZoneCount: store.NewColumn[int32, ZoneCount](relational.Key(), "zone_count"),
})

type zonesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[Zone]
	// ID filters and sorts by id.
	ID store.Text[Zone]
	// Version filters and sorts by version.
	Version store.Column[int64, Zone]
	// Name filters and sorts by name.
	Name store.Text[Zone]
	// Boundary filters and sorts by boundary.
	Boundary store.Shape[Zone]
}

// Zones is the typed handle for the zones table.
var Zones = store.NewTable[Zone](relational.Key(), "zones", true, zonesColumns{
	Tenant:   store.Text[Zone]{Column: store.NewColumn[string, Zone](relational.Key(), "tenant")},
	ID:       store.Text[Zone]{Column: store.NewColumn[string, Zone](relational.Key(), "id")},
	Version:  store.NewColumn[int64, Zone](relational.Key(), "version"),
	Name:     store.Text[Zone]{Column: store.NewColumn[string, Zone](relational.Key(), "name")},
	Boundary: store.Shape[Zone]{Column: store.NewColumn[platform.Area, Zone](relational.Key(), "boundary")},
})
