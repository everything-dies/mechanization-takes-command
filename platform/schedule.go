package platform

import (
	"context"
	"time"
)

// ScheduleKey identifies a schedule in a region or one of its tenants.
type ScheduleKey struct {
	Region string
	Tenant string
	Name   string
}

// Lease grants a single owner the right to work on an occurrence until Until.
type Lease struct {
	Key         ScheduleKey
	ScheduledAt time.Time
	Token       int64
	AcquiredAt  time.Time
	Until       time.Time
	SweepAfter  *string
}

// TickDecision is the persisted outcome for an occurrence: acquired, duplicate, busy or early.
type TickDecision struct {
	Lease    Lease
	Acquired bool
	Outcome  string
}

// ScheduleTicks holds the durable tick and outcome totals for one job and region.
type ScheduleTicks struct {
	Region  string
	Job     string
	Total   int64
	Busy    int64
	Ran     int64
	Idle    int64
	Skipped int64
	Failed  int64
}

// ScheduleStore coordinates occurrences and checks their fences against the database clock.
type ScheduleStore interface {
	// Decide records an occurrence and acquires its lease if eligible. The maximum hold cannot renew.
	// Cron uses the UTC minute. Fixed intervals use t.Truncate(interval).UTC().
	Decide(ctx context.Context, key ScheduleKey, scheduledAt time.Time, minHold time.Duration, maxHold time.Duration) (TickDecision, error)
	// Check rejects an expired lease or a stale owner token in the business transaction.
	Check(ctx context.Context, tx Tx, lease Lease) error
	// Finish releases a current lease while preserving its occurrence and minimum hold.
	Finish(ctx context.Context, lease Lease, outcome string) error
	// SaveSweepCursor commits the next starting point under the current lease. Nil wraps to the beginning.
	SaveSweepCursor(ctx context.Context, lease Lease, after *string) error
	// Ticks reads durable totals aggregated across tenant scopes.
	Ticks(ctx context.Context, region string) ([]ScheduleTicks, error)
}

// MaxSweepPageSize bounds the number of keys read per sweep page.
const MaxSweepPageSize = 1000

// Occurrences computes the next scheduled instant after a given time.
type Occurrences interface {
	Next(after time.Time) (time.Time, error)
}

// DatasetKey identifies a published dataset in a region or tenant.
type DatasetKey struct {
	Region string
	Tenant string
	Name   string
}

// Publication identifies the current immutable dataset object and its generation.
type Publication struct {
	Key         DatasetKey
	Schema      int
	Generation  int64
	Object      FileInfo
	PublishedAt time.Time
}

// Publications reads and advances the current publication under a schedule fence.
type Publications interface {
	Current(ctx context.Context, key DatasetKey) (Publication, error)
	Publish(ctx context.Context, tx Tx, lease Lease, publication Publication) (Publication, error)
}
