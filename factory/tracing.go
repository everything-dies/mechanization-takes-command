package factory

import (
	"context"
	"net/http"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var w3cTracePropagator = propagation.TraceContext{}

func (runtime *Runtime) startHTTPSpan(ctx context.Context, request *http.Request, feature, route string) (context.Context, trace.Span) {
	extracted := w3cTracePropagator.Extract(ctx, propagation.HeaderCarrier(request.Header))
	return runtime.Deps.Tracer.Start(extracted, "mtc.http "+feature,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("mtc.feature", feature),
			attribute.String("http.route", route),
			attribute.String("mtc.trace_id", platform.TraceID(ctx)),
		),
	)
}

func finishHTTPSpan(span trace.Span, tenant string, status int) {
	if span == nil {
		return
	}
	span.SetAttributes(
		attribute.String("mtc.tenant", tenant),
		attribute.Int("http.response.status_code", status),
	)
	if status >= http.StatusInternalServerError {
		span.SetStatus(codes.Error, http.StatusText(status))
	}
	span.End()
}

func (runtime *Runtime) startTxSpan(ctx context.Context, scope featureScope, tenant string) (context.Context, trace.Span) {
	isolation := string(scope.isolation)
	if isolation == "" {
		isolation = "read_committed"
	}
	return runtime.Deps.Tracer.Start(ctx, "mtc.tx "+scope.name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("mtc.feature", scope.name),
			attribute.String("mtc.tenant", scope.storageTenant(tenant)),
			attribute.Bool("mtc.tx.readonly", scope.readOnly),
			attribute.String("mtc.tx.isolation", isolation),
		),
	)
}

func finishErrSpan(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, safeReason(err))
	}
	span.End()
}

func (runtime *Runtime) startSagaSpan(ctx context.Context, sagaName, stepName string, undo bool) (context.Context, trace.Span) {
	op := "mtc.saga.step "
	if undo {
		op = "mtc.saga.undo "
	}
	return runtime.Deps.Tracer.Start(ctx, op+stepName,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("mtc.saga", sagaName),
			attribute.String("mtc.saga.step", stepName),
			attribute.Bool("mtc.saga.undo", undo),
		),
	)
}
