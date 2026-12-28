package factory

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

// RegisterPoll observes selected rows outside the database, then reconciles only the version observed.
func RegisterPoll[Row, Columns, Observation any](runtime *Runtime, service *Service, task ScheduleTask, table store.Table[Row, Columns], size int,
	identity func(Row) string, selectRows func(Tick) store.Filter[Row], observe func(context.Context, Services, Row, Tick) (Observation, error),
	reconcile func(context.Context, Env, Row, Observation, Tick) error) error {
	if size < 1 || size > platform.MaxSweepPageSize || identity == nil || selectRows == nil || observe == nil || reconcile == nil {
		return errors.New("invalid poll page size or contracts")
	}
	task.Task = "poll"
	task.poll = func(ctx, parent context.Context, env Env, tick Tick, lease platform.Lease) (bool, error) {
		services := scheduleServices(runtime, task)
		stopAt := runtime.Deps.Clock.Now().Add(task.Deadline)
		filter := selectRows(tick)
		read := (featureScope{name: task.Name, readOnly: true}).context(ctx)
		fenced := context.WithValue(ctx, scheduleLeaseKey{}, lease)
		return runtime.sweep(ctx, parent, lease, stopAt, func(after *string) ([]string, bool, error) {
			var keys []string
			var more bool
			err := runtime.transaction(read, tick.Tenant, func(tx *traced) error {
				var err error
				keys, more, err = table.Keys(read, tx, filter, after, size)
				return err
			})
			return keys, more, err
		}, func(key string) (bool, error) {
			var observed Row
			if err := runtime.transaction(read, tick.Tenant, func(tx *traced) error {
				var err error
				observed, err = table.Get(read, tx, key)
				return err
			}); err != nil {
				if errors.Is(err, platform.ErrNotFound) {
					return false, nil
				}
				return false, err
			}
			observedIdentity := identity(observed)
			answer, err := observe(ctx, services, observed, tick)
			if err != nil {
				return true, err
			}
			matched := false
			err = runtime.transaction(fenced, tick.Tenant, func(tx *traced) error {
				current, loadErr := table.MatchForUpdate(fenced, tx, key, filter)
				if errors.Is(loadErr, platform.ErrNotFound) {
					return nil
				}
				if loadErr != nil {
					return loadErr
				}
				if identity(current) != observedIdentity {
					return nil
				}
				matched = true
				itemEnv := env
				itemEnv.Tx = tx
				return reconcile(fenced, itemEnv, current, answer, tick)
			})
			return matched, err
		})
	}
	return RegisterSchedule(runtime, service, task)
}
