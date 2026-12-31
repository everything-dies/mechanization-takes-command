package host

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

type poolStatSnapshot struct {
	acquired        int64
	idle            int64
	total           int64
	max             int64
	emptyAcquires   int64
	acquireDuration time.Duration
}

func pgxPoolSnapshot(pool *pgxpool.Pool) func() poolStatSnapshot {
	return func() poolStatSnapshot {
		s := pool.Stat()
		return poolStatSnapshot{
			acquired:        int64(s.AcquiredConns()),
			idle:            int64(s.IdleConns()),
			total:           int64(s.TotalConns()),
			max:             int64(s.MaxConns()),
			emptyAcquires:   s.EmptyAcquireCount(),
			acquireDuration: s.AcquireDuration(),
		}
	}
}

// registerPoolMetrics attaches zero-hot-path-allocation OTel observable instruments for pgxpool saturation.
func registerPoolMetrics(meter metric.Meter, sample func() poolStatSnapshot) (metric.Registration, error) {
	if meter == nil || sample == nil {
		return nil, nil
	}
	acquired, err := meter.Int64ObservableGauge("db_pool_acquired_connections", metric.WithDescription("Currently acquired PostgreSQL pool connections"))
	if err != nil {
		return nil, err
	}
	idle, err := meter.Int64ObservableGauge("db_pool_idle_connections", metric.WithDescription("Currently idle PostgreSQL pool connections"))
	if err != nil {
		return nil, err
	}
	total, err := meter.Int64ObservableGauge("db_pool_total_connections", metric.WithDescription("Total open PostgreSQL pool connections"))
	if err != nil {
		return nil, err
	}
	maxConns, err := meter.Int64ObservableGauge("db_pool_max_connections", metric.WithDescription("Configured maximum PostgreSQL pool connections"))
	if err != nil {
		return nil, err
	}
	emptyAcquires, err := meter.Int64ObservableCounter("db_pool_empty_acquires_total", metric.WithDescription("Connection acquires that waited because the pool was empty"))
	if err != nil {
		return nil, err
	}
	acquireDuration, err := meter.Float64ObservableCounter("db_pool_acquire_duration_seconds_total", metric.WithUnit("s"), metric.WithDescription("Cumulative time spent waiting to acquire a PostgreSQL pool connection"))
	if err != nil {
		return nil, err
	}
	reg, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		snap := sample()
		obs.ObserveInt64(acquired, snap.acquired)
		obs.ObserveInt64(idle, snap.idle)
		obs.ObserveInt64(total, snap.total)
		obs.ObserveInt64(maxConns, snap.max)
		obs.ObserveInt64(emptyAcquires, snap.emptyAcquires)
		obs.ObserveFloat64(acquireDuration, snap.acquireDuration.Seconds())
		return nil
	}, acquired, idle, total, maxConns, emptyAcquires, acquireDuration)
	if err != nil {
		otel.Handle(err)
		return nil, err
	}
	return reg, nil
}
