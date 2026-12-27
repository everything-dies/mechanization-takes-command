package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ScheduleStore persists schedule ownership and occurrence watermarks.
type ScheduleStore struct{ pool *pgxpool.Pool }

const regionalScheduleTenant = "__service_contracts_regional_schedule__"

var _ platform.ScheduleStore = (*ScheduleStore)(nil)

// NewScheduleStore builds a schedule adapter over the regional pool.
func NewScheduleStore(pool *pgxpool.Pool) *ScheduleStore { return &ScheduleStore{pool: pool} }

func validScheduleKey(key platform.ScheduleKey) bool {
	return key.Region != "" && key.Tenant != platform.EveryTenant && key.Tenant != regionalScheduleTenant &&
		key.Tenant != platform.RegionalTenant && key.Name != ""
}

func scheduleTenant(key platform.ScheduleKey) string {
	if key.Tenant == "" {
		return platform.RegionalTenant
	}
	return key.Tenant
}

func setScheduleScope(ctx context.Context, tx pgx.Tx, key platform.ScheduleKey) error {
	_, err := tx.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", scheduleTenant(key))
	return err
}

// Decide records one logical tick and acquires its lease if the occurrence was not held.
func (store *ScheduleStore) Decide(ctx context.Context, key platform.ScheduleKey, scheduledAt time.Time, minHold time.Duration, maxHold time.Duration) (platform.TickDecision, error) {
	if !validScheduleKey(key) || minHold < 0 || maxHold <= 0 || minHold > maxHold {
		return platform.TickDecision{}, fmt.Errorf("%w: invalid schedule key or hold", platform.ErrRejected)
	}
	scheduledAt = scheduledAt.UTC().Truncate(time.Microsecond)
	var decision platform.TickDecision
	err := pgx.BeginFunc(ctx, store.pool, func(tx pgx.Tx) error {
		if err := setScheduleScope(ctx, tx, key); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO public.schedule_state (tenant, id, region, tenant_scope, job_name)
			VALUES ($1, jsonb_build_array($2::text, $3::text, $4::text)::text, $2, $3, $4) ON CONFLICT DO NOTHING`,
			scheduleTenant(key), key.Region, key.Tenant, key.Name); err != nil {
			return err
		}
		var watermark *time.Time
		var token int64
		var lockedUntil *time.Time
		var sweepAfter *string
		if err := tx.QueryRow(ctx, `SELECT last_scheduled_at, owner_token, locked_until, sweep_after
			FROM public.schedule_state WHERE region = $1 AND tenant_scope = $2 AND job_name = $3 FOR UPDATE`,
			key.Region, key.Tenant, key.Name).Scan(&watermark, &token, &lockedUntil, &sweepAfter); err != nil {
			return err
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		switch {
		case scheduledAt.After(now):
			decision.Outcome = "early"
			return nil
		case watermark != nil && !scheduledAt.After(*watermark):
			decision.Outcome = "duplicate"
			return nil
		}
		if lockedUntil != nil && lockedUntil.After(scheduledAt) {
			_, err := tx.Exec(ctx, `UPDATE public.schedule_state SET last_scheduled_at = $4, version = version + 1,
				ticks_total = ticks_total + 1, busy_total = busy_total + 1, skipped_total = skipped_total + 1
				WHERE region = $1 AND tenant_scope = $2 AND job_name = $3`, key.Region, key.Tenant, key.Name, scheduledAt)
			decision.Outcome = "busy"
			return err
		}
		maxMicros := durationMicros(maxHold)
		minMicros := durationMicros(minHold)
		var until, minEnd time.Time
		if err := tx.QueryRow(ctx, `SELECT $1::timestamptz + $2::bigint * interval '1 microsecond',
			$1::timestamptz + $3::bigint * interval '1 microsecond'`, now, maxMicros, minMicros).Scan(&until, &minEnd); err != nil {
			return err
		}
		token++
		_, err := tx.Exec(ctx, `UPDATE public.schedule_state SET last_scheduled_at = $4, owner_token = $5, version = version + 1,
			acquired_at = $6, min_until = $7, locked_until = $8, last_outcome = 'acquired',
			ticks_total = ticks_total + 1, started_total = started_total + 1,
			failed_total = failed_total + CASE WHEN last_outcome = 'acquired' THEN 1 ELSE 0 END
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3`,
			key.Region, key.Tenant, key.Name, scheduledAt, token, now, minEnd, until)
		if err != nil {
			return err
		}
		decision = platform.TickDecision{
			Lease:    platform.Lease{Key: key, ScheduledAt: scheduledAt, Token: token, AcquiredAt: now, Until: until, SweepAfter: sweepAfter},
			Acquired: true, Outcome: "acquired",
		}
		return nil
	})
	return decision, mapError(err)
}

func durationMicros(duration time.Duration) int64 {
	microseconds := int64(duration / time.Microsecond)
	if duration%time.Microsecond != 0 {
		microseconds++
	}
	return microseconds
}

// Check locks the state row in the business transaction so ownership cannot change before commit.
func (store *ScheduleStore) Check(ctx context.Context, tx platform.Tx, lease platform.Lease) error {
	transaction, ok := tx.(*transaction)
	if !ok || !validScheduleKey(lease.Key) || lease.Token <= 0 || transaction.tenant != scheduleTenant(lease.Key) {
		return fmt.Errorf("%w: schedule fence requires a PostgreSQL transaction and lease", platform.ErrRejected)
	}
	var token int64
	var lockedUntil time.Time
	// A busy decision advances the occurrence watermark without changing the owner.
	err := transaction.native.QueryRow(ctx, `SELECT owner_token, locked_until
		FROM public.schedule_state WHERE region = $1 AND tenant_scope = $2 AND job_name = $3 FOR UPDATE`,
		lease.Key.Region, lease.Key.Tenant, lease.Key.Name).Scan(&token, &lockedUntil)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && token != lease.Token) {
		return platform.ErrLeaseLost
	}
	if err != nil {
		return mapError(err)
	}
	var now time.Time
	if err := transaction.native.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return mapError(err)
	}
	if !lockedUntil.After(now) {
		return platform.ErrLeaseLost
	}
	return nil
}

// Finish shortens the lease after its minimum hold and ignores stale or late releases.
func (store *ScheduleStore) Finish(ctx context.Context, lease platform.Lease, outcome string) error {
	if !validScheduleKey(lease.Key) || lease.Token <= 0 || (outcome != "empty" && outcome != "success" && outcome != "failed") {
		return fmt.Errorf("%w: invalid schedule release", platform.ErrRejected)
	}
	return New(store.pool).Transaction(ctx, platform.TxOptions{Tenant: scheduleTenant(lease.Key)}, func(raw platform.Tx) error {
		if err := store.Check(ctx, raw, lease); errors.Is(err, platform.ErrLeaseLost) {
			return nil
		} else if err != nil {
			return err
		}
		tx := raw.(*transaction)
		_, err := tx.native.Exec(ctx, `UPDATE public.schedule_state SET version = version + 1,
			locked_until = GREATEST(clock_timestamp(), min_until), last_outcome = $5,
			ran_total = ran_total + CASE WHEN $5 = 'success' THEN 1 ELSE 0 END,
			idle_total = idle_total + CASE WHEN $5 = 'empty' THEN 1 ELSE 0 END,
			failed_total = failed_total + CASE WHEN $5 = 'failed' THEN 1 ELSE 0 END
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3 AND owner_token = $4
			AND last_outcome = 'acquired' AND locked_until > clock_timestamp()`,
			lease.Key.Region, lease.Key.Tenant, lease.Key.Name, lease.Token, outcome)
		return err
	})
}

// SaveSweepCursor keeps continuation state in the same row as the fenced lease.
func (store *ScheduleStore) SaveSweepCursor(ctx context.Context, lease platform.Lease, after *string) error {
	if !validScheduleKey(lease.Key) || lease.Key.Tenant == "" || lease.Token <= 0 {
		return fmt.Errorf("%w: a sweep requires a city lease", platform.ErrRejected)
	}
	return New(store.pool).Transaction(ctx, platform.TxOptions{Tenant: lease.Key.Tenant}, func(raw platform.Tx) error {
		tx := raw.(*transaction)
		_, err := tx.native.Exec(ctx, `UPDATE public.schedule_state SET sweep_after = $5, version = version + 1
			WHERE region = $1 AND tenant_scope = $2 AND job_name = $3 AND owner_token = $4`,
			lease.Key.Region, lease.Key.Tenant, lease.Key.Name, lease.Token, after)
		if err != nil {
			return err
		}
		return store.Check(ctx, raw, lease)
	})
}

// Ticks reads durable tick and outcome totals once per region and job, including tenant-scoped jobs.
func (store *ScheduleStore) Ticks(ctx context.Context, region string) ([]platform.ScheduleTicks, error) {
	var totals []platform.ScheduleTicks
	err := pgx.BeginFunc(ctx, store.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", platform.EveryTenant); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT region, job_name, sum(ticks_total)::bigint, sum(busy_total)::bigint,
			sum(ran_total)::bigint, sum(idle_total)::bigint, sum(skipped_total)::bigint, sum(failed_total)::bigint
			FROM public.schedule_state WHERE region = $1 GROUP BY region, job_name ORDER BY region, job_name`, region)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var total platform.ScheduleTicks
			if err := rows.Scan(&total.Region, &total.Job, &total.Total, &total.Busy,
				&total.Ran, &total.Idle, &total.Skipped, &total.Failed); err != nil {
				return err
			}
			totals = append(totals, total)
		}
		return rows.Err()
	})
	return totals, mapError(err)
}

// RegisterTickMetric exposes the durable regional tick totals as an observable counter.
func (store *ScheduleStore) RegisterTickMetric(meter metric.Meter, region string) (metric.Registration, error) {
	counter, err := meter.Int64ObservableCounter("schedule_ticks_total")
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		totals, err := store.Ticks(ctx, region)
		if err != nil {
			return err
		}
		for _, total := range totals {
			for _, outcome := range [...]struct {
				name  string
				count int64
			}{{"ran", total.Ran}, {"idle", total.Idle}, {"skipped", total.Skipped}, {"failed", total.Failed}} {
				observer.ObserveInt64(counter, outcome.count, metric.WithAttributes(attribute.String("feature", total.Job),
					attribute.String("job", total.Job), attribute.String("region", total.Region), attribute.String("outcome", outcome.name)))
			}
		}
		return nil
	}, counter)
}
