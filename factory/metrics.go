package factory

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type metricRuntimeKey struct{}

const (
	// unitKindHandshake counts the handshake of a push ingress. It is not a request that carries a delivery.
	unitKindHandshake = "handshake"
	// outcomeSkipped counts a message that a newer one of its key had already replaced (newest wins). It is not a
	// repeated message.
	outcomeSkipped = "skipped"
	// outcomeDuplicate counts a message that the consumer had already handled.
	outcomeDuplicate = "duplicate"
)

func (runtime *Runtime) metricContext(ctx context.Context, scope featureScope) context.Context {
	if runtime.Deps.Meter != nil {
		ctx = context.WithValue(ctx, metricRuntimeKey{}, runtime)
	}
	return scope.context(ctx)
}

func featureAttribute(ctx context.Context) attribute.KeyValue {
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	return attribute.String("feature", scope.name)
}

// Count records a runtime counter with the feature attached to the current unit.
func (runtime *Runtime) Count(ctx context.Context, name string, attributes ...attribute.KeyValue) {
	runtime.count(ctx, name, 1, attributes...)
}

func (runtime *Runtime) count(ctx context.Context, name string, amount int64, attributes ...attribute.KeyValue) {
	if runtime.Deps.Meter == nil || amount == 0 {
		return
	}
	instrument, ok := runtime.metrics.Load(name)
	if !ok {
		created := counter(runtime.Deps.Meter, name)
		instrument, _ = runtime.metrics.LoadOrStore(name, created)
	}
	if counter, _ := instrument.(metric.Int64Counter); counter != nil {
		counter.Add(ctx, amount, metric.WithAttributes(append(slices.Clone(attributes), featureAttribute(ctx))...))
	}
}

func counter(meter metric.Meter, name string) metric.Int64Counter {
	instrument, err := meter.Int64Counter(name)
	if err != nil {
		otel.Handle(err)
	}
	return instrument
}

func durationHistogram(meter metric.Meter, name string) metric.Float64Histogram {
	instrument, err := meter.Float64Histogram(name, metric.WithUnit("s"))
	if err != nil {
		otel.Handle(err)
	}
	return instrument
}

func statusClass(status int) string {
	switch status / 100 {
	case 1:
		return "1xx"
	case 2:
		return "2xx"
	case 3:
		return "3xx"
	case 4:
		return "4xx"
	case 5:
		return "5xx"
	default:
		return strconv.Itoa(status/100) + "xx"
	}
}

func (runtime *Runtime) recordUnit(ctx context.Context, start time.Time, kind, outcome string) {
	if runtime.Deps.Meter == nil {
		return
	}
	unitKind := attribute.String("kind", kind)
	runtime.Count(ctx, "unit_runs_total", unitKind, attribute.String("outcome", outcome))
	if runtime.unitDuration != nil {
		runtime.unitDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(featureAttribute(ctx), unitKind))
	}
}

func (runtime *Runtime) recordRequest(ctx context.Context, start time.Time, status int) {
	if runtime.Deps.Meter == nil {
		return
	}
	runtime.recordUnit(ctx, start, "request", statusClass(status))
}

func (runtime *Runtime) recordHandshake(ctx context.Context, start time.Time, status int) {
	if runtime.Deps.Meter == nil {
		return
	}
	runtime.recordUnit(ctx, start, unitKindHandshake, statusClass(status))
}

func (runtime *Runtime) recordAbsorbed(ctx context.Context, reason string) {
	if runtime.Deps.Meter == nil {
		return
	}
	runtime.Count(ctx, "unit_absorbed_total", attribute.String("reason", reason))
}

func (runtime *Runtime) recordOutside(ctx context.Context, elapsed time.Duration, service, outcome string) {
	if runtime.Deps.Meter == nil {
		return
	}
	dependency := attribute.String("service", service)
	runtime.Count(ctx, "outside_calls_total", dependency, attribute.String("outcome", outcome))
	if runtime.outsideDuration != nil {
		runtime.outsideDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(featureAttribute(ctx), dependency))
	}
}

func jobOutcome(err error, canRetry bool) string {
	switch {
	case err == nil:
		return "handled"
	case canRetry && !errors.Is(err, platform.ErrRejected):
		return "retry"
	default:
		return "dead"
	}
}
