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

// DriverGroup is the generated database row model.
type DriverGroup = sqlc.DriverGroup

// Facility is the generated database row model.
type Facility = sqlc.Facility

// FreeHourRule is the generated database row model.
type FreeHourRule = sqlc.FreeHourRule

// OutboxDelivery is the generated database row model.
type OutboxDelivery = sqlc.OutboxDelivery

// OutboxMessage is the generated database row model.
type OutboxMessage = sqlc.OutboxMessage

// PricePilot is the generated database row model.
type PricePilot = sqlc.PricePilot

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

// TrackedCapacitySlot is the generated database row model.
type TrackedCapacitySlot = sqlc.TrackedCapacitySlot

// TrackedOperation is the generated database row model.
type TrackedOperation = sqlc.TrackedOperation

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

type driverGroupsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[DriverGroup]
	// ID filters and sorts by id.
	ID store.Text[DriverGroup]
	// Version filters and sorts by version.
	Version store.Column[int64, DriverGroup]
	// Revision filters and sorts by revision.
	Revision store.Text[DriverGroup]
	// Name filters and sorts by name.
	Name store.Text[DriverGroup]
	// Generation filters and sorts by generation.
	Generation store.Text[DriverGroup]
}

// DriverGroups is the typed handle for the driver_groups table.
var DriverGroups = store.NewTable[DriverGroup](relational.Key(), "driver_groups", true, driverGroupsColumns{
	Tenant:     store.Text[DriverGroup]{Column: store.NewColumn[string, DriverGroup](relational.Key(), "tenant")},
	ID:         store.Text[DriverGroup]{Column: store.NewColumn[string, DriverGroup](relational.Key(), "id")},
	Version:    store.NewColumn[int64, DriverGroup](relational.Key(), "version"),
	Revision:   store.Text[DriverGroup]{Column: store.NewColumn[string, DriverGroup](relational.Key(), "revision")},
	Name:       store.Text[DriverGroup]{Column: store.NewColumn[string, DriverGroup](relational.Key(), "name")},
	Generation: store.Text[DriverGroup]{Column: store.NewColumn[string, DriverGroup](relational.Key(), "generation")},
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

type freeHourRulesColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[FreeHourRule]
	// ID filters and sorts by id.
	ID store.Text[FreeHourRule]
	// Version filters and sorts by version.
	Version store.Column[int64, FreeHourRule]
	// Minutes filters and sorts by minutes.
	Minutes store.Column[int64, FreeHourRule]
}

// FreeHourRules is the typed handle for the free_hour_rules table.
var FreeHourRules = store.NewTable[FreeHourRule](relational.Key(), "free_hour_rules", true, freeHourRulesColumns{
	Tenant:  store.Text[FreeHourRule]{Column: store.NewColumn[string, FreeHourRule](relational.Key(), "tenant")},
	ID:      store.Text[FreeHourRule]{Column: store.NewColumn[string, FreeHourRule](relational.Key(), "id")},
	Version: store.NewColumn[int64, FreeHourRule](relational.Key(), "version"),
	Minutes: store.NewColumn[int64, FreeHourRule](relational.Key(), "minutes"),
})

type pricePilotsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[PricePilot]
	// ID filters and sorts by id.
	ID store.Text[PricePilot]
	// Version filters and sorts by version.
	Version store.Column[int64, PricePilot]
	// StartsAt filters and sorts by starts_at.
	StartsAt store.Column[pgtype.Timestamptz, PricePilot]
	// EndsAt filters and sorts by ends_at.
	EndsAt store.Column[pgtype.Timestamptz, PricePilot]
	// Status filters and sorts by status.
	Status store.Text[PricePilot]
}

// PricePilots is the typed handle for the price_pilots table.
var PricePilots = store.NewTable[PricePilot](relational.Key(), "price_pilots", true, pricePilotsColumns{
	Tenant:   store.Text[PricePilot]{Column: store.NewColumn[string, PricePilot](relational.Key(), "tenant")},
	ID:       store.Text[PricePilot]{Column: store.NewColumn[string, PricePilot](relational.Key(), "id")},
	Version:  store.NewColumn[int64, PricePilot](relational.Key(), "version"),
	StartsAt: store.NewColumn[pgtype.Timestamptz, PricePilot](relational.Key(), "starts_at"),
	EndsAt:   store.NewColumn[pgtype.Timestamptz, PricePilot](relational.Key(), "ends_at"),
	Status:   store.Text[PricePilot]{Column: store.NewColumn[string, PricePilot](relational.Key(), "status")},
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

type tenantsColumns struct {
	// ID filters and sorts by id.
	ID store.Text[Tenant]
	// Region filters and sorts by region.
	Region store.Text[Tenant]
	// Name filters and sorts by name.
	Name store.Text[Tenant]
	// Disabled filters and sorts by disabled.
	Disabled store.Column[bool, Tenant]
	// Version filters and sorts by version.
	Version store.Column[int64, Tenant]
}

// Tenants is the typed handle for the tenants table.
var Tenants = store.NewTable[Tenant](relational.Key(), "tenants", false, tenantsColumns{
	ID:       store.Text[Tenant]{Column: store.NewColumn[string, Tenant](relational.Key(), "id")},
	Region:   store.Text[Tenant]{Column: store.NewColumn[string, Tenant](relational.Key(), "region")},
	Name:     store.Text[Tenant]{Column: store.NewColumn[string, Tenant](relational.Key(), "name")},
	Disabled: store.NewColumn[bool, Tenant](relational.Key(), "disabled"),
	Version:  store.NewColumn[int64, Tenant](relational.Key(), "version"),
})

type trackedCapacitySlotsColumns struct {
	// ID filters and sorts by id.
	ID store.Text[TrackedCapacitySlot]
	// Version filters and sorts by version.
	Version store.Column[int64, TrackedCapacitySlot]
	// Region filters and sorts by region.
	Region store.Text[TrackedCapacitySlot]
	// Feature filters and sorts by feature.
	Feature store.Text[TrackedCapacitySlot]
}

// TrackedCapacitySlots is the typed handle for the tracked_capacity_slots table.
var TrackedCapacitySlots = store.NewTable[TrackedCapacitySlot](relational.Key(), "tracked_capacity_slots", false, trackedCapacitySlotsColumns{
	ID:      store.Text[TrackedCapacitySlot]{Column: store.NewColumn[string, TrackedCapacitySlot](relational.Key(), "id")},
	Version: store.NewColumn[int64, TrackedCapacitySlot](relational.Key(), "version"),
	Region:  store.Text[TrackedCapacitySlot]{Column: store.NewColumn[string, TrackedCapacitySlot](relational.Key(), "region")},
	Feature: store.Text[TrackedCapacitySlot]{Column: store.NewColumn[string, TrackedCapacitySlot](relational.Key(), "feature")},
})

type trackedOperationsColumns struct {
	// Tenant filters and sorts by tenant.
	Tenant store.Text[TrackedOperation]
	// ID filters and sorts by id.
	ID store.Text[TrackedOperation]
	// Version filters and sorts by version.
	Version store.Column[int64, TrackedOperation]
	// Feature filters and sorts by feature.
	Feature store.Text[TrackedOperation]
	// Region filters and sorts by region.
	Region store.Text[TrackedOperation]
	// Principal filters and sorts by principal.
	Principal store.Text[TrackedOperation]
	// TraceID filters and sorts by trace_id.
	TraceID store.Text[TrackedOperation]
	// Input filters and sorts by input.
	Input store.Column[[]byte, TrackedOperation]
	// JobID filters and sorts by job_id.
	JobID store.Column[int64, TrackedOperation]
	// JobQueue filters and sorts by job_queue.
	JobQueue store.Text[TrackedOperation]
	// State filters and sorts by state.
	State store.Text[TrackedOperation]
	// Attempts filters and sorts by attempts.
	Attempts store.Column[int32, TrackedOperation]
	// AcceptedAt filters and sorts by accepted_at.
	AcceptedAt store.Column[pgtype.Timestamptz, TrackedOperation]
	// StartedAt filters and sorts by started_at.
	StartedAt store.Column[pgtype.Timestamptz, TrackedOperation]
	// FinishedAt filters and sorts by finished_at.
	FinishedAt store.Column[pgtype.Timestamptz, TrackedOperation]
	// FailureCode filters and sorts by failure_code.
	FailureCode store.Column[pgtype.Text, TrackedOperation]
}

// TrackedOperations is the typed handle for the tracked_operations table.
var TrackedOperations = store.NewTable[TrackedOperation](relational.Key(), "tracked_operations", true, trackedOperationsColumns{
	Tenant:      store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "tenant")},
	ID:          store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "id")},
	Version:     store.NewColumn[int64, TrackedOperation](relational.Key(), "version"),
	Feature:     store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "feature")},
	Region:      store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "region")},
	Principal:   store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "principal")},
	TraceID:     store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "trace_id")},
	Input:       store.NewColumn[[]byte, TrackedOperation](relational.Key(), "input"),
	JobID:       store.NewColumn[int64, TrackedOperation](relational.Key(), "job_id"),
	JobQueue:    store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "job_queue")},
	State:       store.Text[TrackedOperation]{Column: store.NewColumn[string, TrackedOperation](relational.Key(), "state")},
	Attempts:    store.NewColumn[int32, TrackedOperation](relational.Key(), "attempts"),
	AcceptedAt:  store.NewColumn[pgtype.Timestamptz, TrackedOperation](relational.Key(), "accepted_at"),
	StartedAt:   store.NewColumn[pgtype.Timestamptz, TrackedOperation](relational.Key(), "started_at"),
	FinishedAt:  store.NewColumn[pgtype.Timestamptz, TrackedOperation](relational.Key(), "finished_at"),
	FailureCode: store.NewColumn[pgtype.Text, TrackedOperation](relational.Key(), "failure_code"),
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
