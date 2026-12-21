package factory

import (
	"context"
	"errors"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

// RegisterSweep connects a table's typed predicate and locked item contract to a schedule.
func RegisterSweep[Row, Columns any](runtime *Runtime, service *Service, task ScheduleTask, table store.Table[Row, Columns], size int, age time.Duration,
	selectRows func(Tick) store.Filter[Row], reconcile func(context.Context, Env, Row, Tick) error) error {
	if size < 1 || size > platform.MaxSweepPageSize || age < 0 || selectRows == nil || reconcile == nil {
		return errors.New("invalid sweep page size, age or contracts")
	}
	task.Task, task.age = "sweep", age
	task.sweep = func(ctx, parent context.Context, env Env, tick Tick, lease platform.Lease) (bool, error) {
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
			matched := false
			err := runtime.transaction(fenced, tick.Tenant, func(tx *traced) error {
				item, err := table.MatchForUpdate(fenced, tx, key, filter)
				if errors.Is(err, platform.ErrNotFound) {
					return nil
				}
				if err != nil {
					return err
				}
				matched = true
				itemEnv := env
				itemEnv.Tx = tx
				return reconcile(fenced, itemEnv, item, tick)
			})
			return matched, err
		})
	}
	return RegisterSchedule(runtime, service, task)
}

func (runtime *Runtime) sweep(ctx, parent context.Context, lease platform.Lease, stopAt time.Time,
	keys func(*string) ([]string, bool, error), item func(string) (bool, error)) (bool, error) {
	after := lease.SweepAfter
	var firstError error
	worked := false
	for ctx.Err() == nil && runtime.Deps.Clock.Now().Before(stopAt) {
		page, more, err := keys(after)
		if err != nil {
			return worked, errors.Join(firstError, err)
		}
		processed := 0
		for _, key := range page {
			if ctx.Err() != nil {
				break
			}
			matched, err := item(key)
			if errors.Is(err, platform.ErrLeaseLost) {
				return worked, errors.Join(firstError, err)
			}
			worked = worked || matched
			if firstError == nil {
				firstError = err
			}
			processed++
		}
		if err := parent.Err(); err != nil {
			return worked, errors.Join(firstError, err)
		}
		end := !more && processed == len(page)
		if processed > 0 || (end && after != nil) {
			if end {
				after = nil
			} else {
				after = &page[processed-1]
			}
			// A timed out item must not pin the next run to its page.
			checkpoint, cancel := context.WithTimeout(parent, 5*time.Second)
			err := runtime.Deps.Schedules.SaveSweepCursor(checkpoint, lease, after)
			cancel()
			if err != nil {
				return worked, errors.Join(firstError, err)
			}
		}
		if end {
			break
		}
	}
	return worked, errors.Join(firstError, ctx.Err())
}
