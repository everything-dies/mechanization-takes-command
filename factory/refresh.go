package factory

import (
	"context"
	"errors"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// RegisterRefresh reads bounded outside pages and commits each observation in its own fenced transaction.
func RegisterRefresh[Observation any](runtime *Runtime, service *Service, task ScheduleTask, size int,
	fetch func(context.Context, Services, Tick, PageRequest) (Page[Observation], error),
	reconcile func(context.Context, Env, Observation, Tick) error) error {
	if size < 1 || size > platform.MaxSweepPageSize || fetch == nil || reconcile == nil {
		return errors.New("invalid refresh page size or contracts")
	}
	task.Task = "refresh"
	task.refresh = func(ctx, parent context.Context, services Services, tick Tick, lease platform.Lease) (bool, error) {
		fenced := context.WithValue(ctx, scheduleLeaseKey{}, lease)
		seen := make(map[string]bool)
		cursor, worked := "", false
		var firstError error
		for {
			if err := ctx.Err(); err != nil {
				return worked, errors.Join(firstError, err)
			}
			if seen[cursor] {
				return worked, errors.Join(firstError, errors.New("refresh repeated a continuation cursor"))
			}
			seen[cursor] = true
			page, err := fetch(ctx, services, tick, PageRequest{Cursor: cursor, Limit: size})
			if err != nil {
				return worked, errors.Join(firstError, err)
			}
			if len(page.Items) > size {
				return worked, errors.Join(firstError, fmt.Errorf("refresh returned %d items for limit %d", len(page.Items), size))
			}
			if page.Next != "" && seen[page.Next] {
				return worked, errors.Join(firstError, errors.New("refresh repeated a continuation cursor"))
			}
			for _, item := range page.Items {
				if err := ctx.Err(); err != nil {
					return worked, errors.Join(firstError, err)
				}
				err := runtime.transaction(fenced, tick.Tenant, func(tx *traced) error {
					env := Env{Tx: tx, Caller: platform.Identity{Tenant: tick.Tenant}, Clock: runtime.Deps.Clock,
						Flags: runtime.flags(fenced, tick.Tenant, task.Flags)}
					return reconcile(fenced, env, item, tick)
				})
				if errors.Is(err, platform.ErrLeaseLost) {
					return worked, errors.Join(firstError, err)
				}
				worked = true
				if firstError == nil {
					firstError = err
				}
			}
			if page.Next == "" {
				return worked, firstError
			}
			cursor = page.Next
		}
	}
	return RegisterSchedule(runtime, service, task)
}
