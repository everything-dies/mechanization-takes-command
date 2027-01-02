package factory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func (runtime *Runtime) registerRelays(workers map[string]int) error {
	if len(workers) == 0 || runtime.Deps.Sinks == nil {
		return nil
	}
	jobs, ok := runtime.Deps.Jobs.(platform.RelayJobs)
	if !ok || runtime.Deps.Store == nil {
		return errors.New("outbox relay requires a store and a relay job adapter")
	}
	for _, name := range slices.Sorted(maps.Keys(workers)) {
		sink, ok := runtime.Deps.Sinks.Lookup(name)
		if !ok || sink == nil {
			return fmt.Errorf("outbox sink %q is not configured", name)
		}
		if err := jobs.RegisterRelay(name, workers[name], func(ctx context.Context, job platform.JobRef, id string, attempt, limit int, persistTimeout time.Duration) error {
			ctx = runtime.metricContext(ctx, featureScope{name: "outbox-relay"})
			started := time.Now()
			err := runtime.relay(ctx, sink, job, id, attempt, limit, persistTimeout)
			runtime.recordUnit(ctx, started, "job", jobOutcome(err, attempt < limit))
			return err
		}); err != nil {
			return err
		}
	}
	return runtime.registerOutboxUpkeep()
}

func isTransientRelayStoreError(err error) bool {
	return errors.Is(err, platform.ErrRetryTransaction) ||
		errors.Is(err, platform.ErrUnavailable) ||
		errors.Is(err, platform.ErrTimeout)
}

func (runtime *Runtime) relay(ctx context.Context, sink platform.Sink, job platform.JobRef, id string, attempt, limit int, persistTimeout time.Duration) error {
	var tenant string
	lookup := (featureScope{everyTenant: true, readOnly: true}).context(ctx)
	err := runtime.relayTransaction(lookup, platform.EveryTenant, func(_ *traced, relay platform.RelayTx) error {
		var lookupError error
		tenant, lookupError = relay.DeliveryTenant(lookup, job, id, runtime.Deps.Region)
		return lookupError
	})
	if errors.Is(err, platform.ErrNotFound) {
		return platform.ErrRejected
	}
	if err != nil {
		if isTransientRelayStoreError(err) {
			return platform.ErrDeferJob
		}
		return err
	}

	var event platform.Outbound
	var delivery platform.Delivery
	var state string
	read := (featureScope{readOnly: true}).context(ctx)
	err = runtime.relayTransaction(read, tenant, func(_ *traced, relay platform.RelayTx) error {
		var loadError error
		delivery, event, state, loadError = relay.LoadDelivery(read, job, id)
		return loadError
	})
	if err != nil {
		if isTransientRelayStoreError(err) {
			return platform.ErrDeferJob
		}
		return err
	}
	if state == "failed" {
		return platform.ErrRejected
	}

	ctx = platform.WithTrace(ctx, event.TraceID)
	write := (featureScope{isolation: platform.RepeatableRead}).context(ctx)
	if state == "sent" {
		return runtime.relayTransaction(write, tenant, func(tx *traced, _ platform.RelayTx) error {
			return runtime.Deps.Jobs.Complete(write, tx, job)
		})
	}

	delivery.Attempt = attempt
	sendError := sink.Send(ctx, event, delivery)
	code := ""
	outcome := "sent"
	switch {
	case errors.Is(sendError, platform.ErrRejected):
		code, outcome = "refused", "refused"
	case sendError != nil && attempt >= limit:
		code, outcome = "exhausted", "exhausted"
	case sendError != nil:
		outcome = "retryable"
	}
	if outcome != "retryable" {
		// Record an acknowledgment or failure even if the send consumed the attempt's deadline.
		persist, cancel := context.WithTimeout(context.WithoutCancel(write), persistTimeout)
		defer cancel()
		if err := runtime.finishRelay(persist, tenant, job, id, attempt, event.Topic, code); err != nil {
			if code == "" && isTransientRelayStoreError(err) {
				// Sink delivery already succeeded; snooze so the completion write is not lost to attempt exhaustion.
				return platform.ErrDeferJob
			}
			return platform.ErrUnavailable
		}
	}
	if runtime.Deps.Logger != nil {
		runtime.Deps.Logger.Log(ctx, "outbox.delivery", map[string]any{
			"tenant": tenant, "event": event.ID, "delivery": id, "sink": job.Queue, "attempt": attempt, "outcome": outcome,
		})
	}
	if code == "refused" {
		return platform.ErrRejected
	}
	if sendError != nil {
		return platform.ErrUnavailable
	}
	return nil
}

func (runtime *Runtime) finishRelay(ctx context.Context, tenant string, job platform.JobRef, id string, attempt int, topic, code string) error {
	var outcome flowOutcome
	flow := runtime.flowRelays[topic]
	err := runtime.retrySerializable(ctx, 2, func() error {
		return runtime.relayTransaction(ctx, tenant, func(tx *traced, relay platform.RelayTx) error {
			if err := relay.FinishDelivery(ctx, job, id, attempt, code); err != nil {
				return err
			}
			if flow.finish != nil {
				var err error
				outcome, err = flow.finish(ctx, runtime, tx, id, code)
				if err != nil {
					return err
				}
			}
			if code != "" {
				// River finalizes refusals and exhausted attempts from the worker result.
				return nil
			}
			return runtime.Deps.Jobs.Complete(ctx, tx, job)
		})
	})
	if err == nil {
		outcome.count(ctx, runtime, flow.feature)
	}
	return err
}

func (runtime *Runtime) relayTransaction(ctx context.Context, tenant string, work func(*traced, platform.RelayTx) error) error {
	if tenant == regionalTenant {
		scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
		scope.regional = true
		ctx, tenant = scope.context(ctx), ""
	}
	return runtime.transaction(ctx, tenant, func(tx *traced) error {
		relay, ok := tx.raw.(platform.RelayTx)
		if !ok {
			return errors.New("outbox relay requires a relay transaction")
		}
		return work(tx, relay)
	})
}
