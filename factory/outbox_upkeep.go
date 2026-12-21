package factory

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func (runtime *Runtime) registerOutboxUpkeep() error {
	intervals := runtime.Deps.Intervals
	for _, name := range []string{"retainSent", "alertAfter", "alertEvery"} {
		if intervals[name] <= 0 {
			return fmt.Errorf("outbox upkeep requires a positive deployment interval %q", name)
		}
	}
	store, hasStore := runtime.Deps.Store.(platform.OutboxUpkeepStore)
	jobs, hasJobs := runtime.Deps.Jobs.(platform.OutboxUpkeepJobs)
	if !hasStore || !hasJobs || runtime.Deps.Region == "" {
		return errors.New("outbox upkeep requires a region, an upkeep store and an upkeep job adapter")
	}

	retainSent, alertAfter, alertEvery := intervals["retainSent"], intervals["alertAfter"], intervals["alertEvery"]
	now := time.Now
	if runtime.Deps.Clock != nil {
		now = runtime.Deps.Clock.Now
	}
	meter := runtime.Deps.Meter
	if meter == nil {
		meter = otel.Meter("service-contracts")
	}
	stalled := counter(meter, "outbox_stalled_deliveries_total")
	return jobs.RegisterOutboxUpkeep(alertEvery, func(ctx context.Context) error {
		ctx = runtime.metricContext(ctx, featureScope{name: "outbox-upkeep"})
		started := time.Now()
		err := store.UpkeepOutbox(ctx, runtime.Deps.Region, now(), retainSent, alertAfter, alertEvery, func(alert platform.OutboxAlert) {
			trace := platform.WithTrace(ctx, alert.TraceID)
			fields := map[string]any{
				"tenant": alert.Tenant, "event": alert.EventID, "delivery": alert.DeliveryID, "sink": alert.Sink,
				"age": alert.Age, "state": alert.State, "errorCode": alert.ErrorCode,
			}
			if runtime.Deps.Logger != nil {
				runtime.Deps.Logger.Log(trace, "outbox.stalled", fields)
			} else {
				slog.WarnContext(trace, "outbox.stalled", "traceId", alert.TraceID, "delivery", fields)
			}
			if stalled != nil {
				stalled.Add(trace, 1, metric.WithAttributes(featureAttribute(trace), attribute.String("sink", alert.Sink), attribute.String("state", alert.State)))
			}
		})
		runtime.recordUnit(ctx, started, "job", jobOutcome(err, true))
		return err
	})
}
