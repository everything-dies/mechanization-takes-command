package factory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

var errScheduleEarly = errors.New("schedule occurrence is early")

type scheduleLeaseKey struct{}

type scheduleWorker struct {
	runtime *Runtime
	task    ScheduleTask
	cancel  context.CancelFunc
	done    chan struct{}
}

func newScheduleWorker(runtime *Runtime, task ScheduleTask) *scheduleWorker {
	return &scheduleWorker{runtime: runtime, task: task, done: make(chan struct{})}
}

func (worker *scheduleWorker) start() {
	ctx, cancel := context.WithCancel(context.Background())
	worker.cancel = cancel
	go worker.run(ctx)
}

func (worker *scheduleWorker) close() { worker.cancel() }
func (worker *scheduleWorker) wait()  { <-worker.done }

func (worker *scheduleWorker) run(ctx context.Context) {
	defer close(worker.done)
	clock := worker.runtime.Deps.Clock
	for ctx.Err() == nil {
		now := clock.Now()
		if occurrence, err := worker.task.latest(now); err == nil {
			worker.dispatch(ctx, occurrence)
		} else {
			worker.logFailure(ctx, "", "occurrence")
		}
		next, err := worker.task.next(now)
		wait := next.Sub(clock.Now())
		if err != nil || !next.After(now) {
			wait = time.Second
		}
		if wait > 0 && clock.Sleep(ctx, wait) != nil {
			return
		}
	}
}

func (worker *scheduleWorker) dispatch(ctx context.Context, occurrence time.Time) {
	deps, task := worker.runtime.Deps, worker.task
	clock := deps.Clock
	next, err := task.next(occurrence)
	if err != nil {
		worker.logFailure(ctx, "", "occurrence wait")
		return
	}
	policy := retrypolicy.NewBuilder[[]string]().
		HandleIf(func(_ []string, err error) bool {
			return errors.Is(err, platform.ErrRetryTransaction) || DefaultTransient(err)
		}).WithMaxRetries(-1).WithBackoff(100*time.Millisecond, time.Second).Build()
	listing, cancelListing := context.WithCancel(ctx)
	go func() {
		defer cancelListing()
		_ = clock.Sleep(listing, max(0, next.Sub(clock.Now())))
	}()
	tenants, err := failsafe.With(policy).WithContext(listing).Get(func() ([]string, error) {
		return scheduledTenants(listing, deps, task.Scope)
	})
	cancelListing()
	if err != nil {
		// The next occurrence also cancels the listing. Only a stop of the service makes no line.
		if ctx.Err() == nil {
			worker.logFailure(ctx, "", "city enumeration")
		}
		return
	}
	for _, tenant := range tenants {
		if ctx.Err() != nil {
			return
		}
		key := platform.ScheduleKey{Region: deps.Region, Tenant: tenant, Name: task.Name}
		current, cancel := context.WithCancel(ctx)
		go func() {
			defer cancel()
			if sleepErr := clock.Sleep(current, max(0, next.Sub(clock.Now()))); sleepErr != nil && current.Err() == nil {
				worker.logFailure(ctx, tenant, "occurrence wait")
			}
		}()
		policy := retrypolicy.NewBuilder[platform.TickDecision]().
			HandleIf(func(_ platform.TickDecision, err error) bool {
				return errors.Is(err, errScheduleEarly) || errors.Is(err, platform.ErrRetryTransaction) || DefaultTransient(err)
			}).WithMaxRetries(-1).WithBackoff(100*time.Millisecond, time.Second).Build()
		decision, err := failsafe.With(policy).WithContext(current).Get(func() (platform.TickDecision, error) {
			decision, err := deps.Schedules.Decide(current, key, occurrence, task.MinHold, task.MaxHold)
			if err == nil && decision.Outcome == "early" {
				return decision, errScheduleEarly
			}
			return decision, err
		})
		cancel()
		if err != nil && !errors.Is(err, context.Canceled) {
			worker.logFailure(ctx, tenant, "lease decision")
			continue
		}
		if decision.Acquired {
			worker.invoke(ctx, decision.Lease)
		}
	}
}

func (worker *scheduleWorker) invoke(ctx context.Context, lease platform.Lease) {
	task := worker.task
	tick := Tick{Region: lease.Key.Region, Tenant: lease.Key.Tenant, ScheduledAt: lease.ScheduledAt.UTC(), StartedAt: lease.AcquiredAt.UTC(),
		Key: fmt.Sprintf("%s/%s/%s/%s", task.Name, lease.Key.Region, lease.Key.Tenant, lease.ScheduledAt.UTC().Format(time.RFC3339Nano))}
	if task.age > 0 {
		tick.Cutoff = tick.StartedAt.Add(-task.age)
	}
	trace := platform.WithTrace(ctx, NewID())
	invocation, cancel := withClockTimeout(trace, worker.runtime.Deps.Clock, task.Deadline)
	defer cancel()
	invocation = worker.runtime.metricContext(invocation, featureScope{name: task.Name, regional: task.Scope == "region", shared: task.Shared})
	started := time.Now()
	env := Env{Caller: platform.Identity{Tenant: tick.Tenant}, Flags: worker.runtime.flags(invocation, tick.Tenant, task.Flags),
		Clock: worker.runtime.Deps.Clock}
	var err error
	worked := true
	switch {
	case task.sweep != nil:
		worked, err = task.sweep(invocation, trace, env, tick, lease)
	case task.poll != nil:
		worked, err = task.poll(invocation, trace, env, tick, lease)
	case task.refresh != nil:
		worked, err = task.refresh(invocation, trace, scheduleServices(worker.runtime, task), tick, lease)
	default:
		fenced := context.WithValue(invocation, scheduleLeaseKey{}, lease)
		err = worker.runtime.transaction(fenced, tick.Tenant, func(tx *traced) error {
			env.Tx = tx
			return task.Run(fenced, env, tick)
		})
	}
	worker.runtime.recordUnit(invocation, started, "job", jobOutcome(err, false))
	outcome := "success"
	switch {
	case err != nil:
		outcome = "failed"
		worker.logFailure(trace, tick.Tenant, "run")
	case !worked:
		outcome = "empty"
	}
	finish, release := context.WithTimeout(context.WithoutCancel(trace), 5*time.Second)
	defer release()
	if err := worker.runtime.Deps.Schedules.Finish(finish, lease, outcome); err != nil {
		worker.logFailure(trace, tick.Tenant, "lease release")
	}
}

func (worker *scheduleWorker) logFailure(ctx context.Context, tenant, reason string) {
	if logger := worker.runtime.Deps.Logger; logger != nil {
		logger.Log(ctx, "schedule.failed", map[string]any{"job": worker.task.Name, "tenant": tenant, "reason": reason})
	}
}

// clockDeadlineContext has its own done channel, so a child context takes its error from Err and not from the
// cancelled context inside.
type clockDeadlineContext struct {
	context.Context
	done chan struct{}
}

func (ctx clockDeadlineContext) Done() <-chan struct{} {
	return ctx.done
}

func (ctx clockDeadlineContext) Err() error {
	if errors.Is(context.Cause(ctx.Context), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ctx.Context.Err()
}

// withClockTimeout is context.WithTimeout on the clock of the service.
func withClockTimeout(parent context.Context, clock platform.Clock, duration time.Duration) (context.Context, context.CancelFunc) {
	base, cancel := context.WithCancelCause(parent)
	done := make(chan struct{})
	context.AfterFunc(base, func() { close(done) })
	sleepDone := make(chan struct{})
	go func() {
		defer close(sleepDone)
		if clock.Sleep(base, duration) == nil {
			cancel(context.DeadlineExceeded)
		}
	}()
	return clockDeadlineContext{Context: base, done: done}, func() {
		cancel(nil)
		<-sleepDone
		<-done
	}
}
