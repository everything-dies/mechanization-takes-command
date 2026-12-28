package factory

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type ensureIntentKey struct{}

type ensureIntentRecorder struct {
	runtime *Runtime
	store   platform.EnsureIntentStore
	intent  platform.EnsureIntent
}

func (recorder ensureIntentRecorder) close(ctx context.Context, intent platform.EnsureIntent, outcome string) error {
	runtime := recorder.runtime
	return runtime.transaction(ctx, intent.Tenant, func(tx *traced) error {
		action, err := recorder.store.CloseEnsureIntent(ctx, tx.raw, intent, outcome)
		if err != nil || action == "" {
			return err
		}
		env := Env{Tx: tx, Caller: platform.Identity{Tenant: intent.Tenant}, Services: Services{Clock: runtime.Deps.Clock}}
		return (AuditSettings{Action: action}).stage(env, tx, intent.Feature, Change{
			Subject: intent.DefinitionHash, Detail: map[string]any{"outcome": outcome},
		}, nil, nil)
	})
}

func (runtime *Runtime) reconcileEnsureIntents(ctx context.Context, tasks []ScheduleTask) error {
	deps := runtime.Deps
	store, ok := deps.Store.(platform.EnsureIntentStore)
	if !ok || deps.Region == "" {
		return nil
	}
	intents, err := store.OpenEnsureIntents(ctx, deps.Region)
	if err != nil {
		return fmt.Errorf("list open ensure intents: %w", err)
	}
	for _, intent := range intents {
		if err := runtime.reconcileEnsureIntent(ctx, tasks, store, intent); err != nil {
			if deps.Logger == nil {
				slog.ErrorContext(ctx, "schedule.ensure.reconcile", "region", intent.Region, "tenant", intent.Tenant, "feature", intent.Feature,
					"definition_hash", intent.DefinitionHash, "error", err.Error())
			} else {
				deps.Logger.Log(ctx, "schedule.ensure.reconcile", map[string]any{
					"region": intent.Region, "tenant": intent.Tenant, "feature": intent.Feature, "definition_hash": intent.DefinitionHash, "error": err.Error(),
				})
			}
		}
	}
	return ctx.Err()
}

func (runtime *Runtime) reconcileEnsureIntent(ctx context.Context, tasks []ScheduleTask, store platform.EnsureIntentStore, intent platform.EnsureIntent) error {
	index := slices.IndexFunc(tasks, func(task ScheduleTask) bool { return task.Name == intent.Feature && task.Task == "ensure" })
	if index < 0 {
		return errors.New("startup ensure schedule is missing")
	}
	task := tasks[index]
	for _, dependency := range task.Requires {
		if !runtime.Services.Has(dependency) {
			return fmt.Errorf("outside service %q is missing", dependency)
		}
	}
	if runtime.Deps.Clock == nil {
		return errors.New("startup ensure reconciliation requires a platform clock")
	}
	ctx, cancel := context.WithTimeout(ctx, task.Deadline)
	defer cancel()
	ctx = runtime.metricContext(platform.WithTrace(ctx, NewID()), featureScope{name: task.Name, regional: intent.Tenant == ""})
	ctx = context.WithValue(ctx, ensureIntentKey{}, ensureIntentRecorder{runtime, store, intent})
	now := runtime.Deps.Clock.Now().UTC()
	return task.Ensure(ctx, scheduleServices(runtime, task), Tick{
		Region: intent.Region, Tenant: intent.Tenant, ScheduledAt: now, StartedAt: now, Key: intent.DefinitionHash,
	})
}
