package factory

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

type scheduleTestStore struct{ platform.Store }

func (store scheduleTestStore) Pending(context.Context) ([]string, error) { return nil, nil }

func (store scheduleTestStore) Transaction(_ context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return work(scheduleTestTx{tenant: options.Tenant})
}

type scheduleTestTx struct {
	platform.Tx
	tenant string
}

type scheduleTestLeases struct {
	platform.ScheduleStore
	clock      platform.Clock
	decide     func(context.Context, platform.ScheduleKey, time.Time, time.Duration, time.Duration) (platform.TickDecision, error)
	mutex      sync.Mutex
	watermarks map[platform.ScheduleKey]time.Time
	acquired   []platform.Lease
	checked    []platform.ScheduleKey
	outcomes   []string
}

func (leases *scheduleTestLeases) Decide(ctx context.Context, key platform.ScheduleKey, at time.Time, minHold, maxHold time.Duration) (platform.TickDecision, error) {
	if leases.decide != nil {
		return leases.decide(ctx, key, at, minHold, maxHold)
	}
	leases.mutex.Lock()
	defer leases.mutex.Unlock()
	if !at.After(leases.watermarks[key]) {
		return platform.TickDecision{Outcome: "duplicate"}, nil
	}
	leases.watermarks[key] = at
	now := leases.clock.Now()
	lease := platform.Lease{Key: key, ScheduledAt: at, Token: int64(len(leases.acquired) + 1), AcquiredAt: now, Until: now.Add(time.Minute)}
	leases.acquired = append(leases.acquired, lease)
	return platform.TickDecision{Acquired: true, Lease: lease}, nil
}
func (leases *scheduleTestLeases) Check(_ context.Context, tx platform.Tx, lease platform.Lease) error {
	leases.mutex.Lock()
	defer leases.mutex.Unlock()
	want := lease.Key.Tenant
	if want == "" {
		want = platform.RegionalTenant
	}
	if tx.(scheduleTestTx).tenant != want {
		return platform.ErrLeaseLost
	}
	leases.checked = append(leases.checked, lease.Key)
	return nil
}
func (leases *scheduleTestLeases) Finish(ctx context.Context, _ platform.Lease, outcome string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	leases.mutex.Lock()
	defer leases.mutex.Unlock()
	leases.outcomes = append(leases.outcomes, outcome)
	return nil
}

type scheduleTestTenants []string

func (tenants scheduleTestTenants) List(_ context.Context, after string, limit int) ([]string, error) {
	for index, tenant := range tenants {
		if tenant > after {
			return tenants[index:min(index+limit, len(tenants))], nil
		}
	}
	return nil, nil
}

type scheduleListFunc func(context.Context, string, int) ([]string, error)

func (list scheduleListFunc) List(ctx context.Context, after string, limit int) ([]string, error) {
	return list(ctx, after, limit)
}

type retryScheduleTestTenants struct {
	scheduleTestTenants
	attempts atomic.Int32
}

func (tenants *retryScheduleTestTenants) List(ctx context.Context, after string, limit int) ([]string, error) {
	if tenants.attempts.Add(1) == 1 {
		return nil, platform.ErrUnavailable
	}
	return tenants.scheduleTestTenants.List(ctx, after, limit)
}

func TestScheduleDispatch(test *testing.T) {
	test.Run("tenant and region counts, replicas, coalescing and partial failure", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			deps, clock, leases := scheduleTestDependencies()
			calls := make(chan Tick, 32)
			run := func(ctx context.Context, env Env, tick Tick) error {
				if tick.Region != deps.Region || tick.Key == "" || env.Caller.Tenant != tick.Tenant || platform.TraceID(ctx) == "" {
					return errors.New("invalid scheduled invocation")
				}
				calls <- tick
				if tick.Tenant == "city-a" {
					return errors.New("one city failed")
				}
				return nil
			}
			tenant := scheduleTestTask("tenant-summary", "tenant", run)
			region := scheduleTestTask("regional-summary", "region", run)
			for range 2 {
				startScheduleTestService(test, deps, tenant, region)
			}
			first := clock.Now()
			synctest.Wait()
			clock.Advance(5*time.Minute + 12*time.Second)
			synctest.Wait()
			close(calls)
			counts := map[time.Time]map[string]int{
				first: {}, first.Add(5 * time.Minute): {},
			}
			for tick := range calls {
				count := counts[tick.ScheduledAt]
				if count == nil {
					test.Fatalf("unexpected occurrence %s", tick.ScheduledAt)
				}
				count[tick.Tenant]++
			}
			for at, count := range counts {
				if len(count) != 3 || count[""] != 1 || count["city-a"] != 1 || count["city-b"] != 1 {
					test.Fatalf("calls at %s = %v", at, count)
				}
			}
			if len(leases.acquired) != 6 || len(leases.checked) != 4 ||
				!slices.Equal(sortedOutcomes(leases), []string{"failed", "failed", "success", "success", "success", "success"}) {
				test.Fatalf("acquired=%v checked=%v outcomes=%v", leases.acquired, leases.checked, leases.outcomes)
			}
			for _, key := range leases.checked {
				if key.Tenant == "city-a" {
					test.Fatalf("failed transaction reached its commit fence: %+v", key)
				}
			}
		})
	})
	test.Run("disabled schedules need neither configuration nor a lease store", func(test *testing.T) {
		deps := platform.Dependencies{Deployment: platform.Deployment{Cron: map[string]string{"off": "-"}}}
		run := func(context.Context, Env, Tick) error { panic("disabled schedule ran") }
		configuredOff := scheduleTestTask("off", "tenant", run)
		regionOff := scheduleTestTask("missing-cron", "region", run)
		regionOff.RegionSwitch = true
		startScheduleTestService(test, deps, configuredOff, regionOff)
	})
	test.Run("stop cancels the current city and skips the next", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			deps, _, leases := scheduleTestDependencies()
			stopped := make(chan error, 1)
			task := scheduleTestTask("tenant-summary", "tenant", func(ctx context.Context, _ Env, _ Tick) error {
				<-ctx.Done()
				stopped <- ctx.Err()
				return nil
			})
			service := startScheduleTestService(test, deps, task)
			synctest.Wait()
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			if err := <-stopped; !errors.Is(err, context.Canceled) {
				test.Fatalf("invocation ended with %v", err)
			}
			if len(leases.acquired) != 1 || leases.acquired[0].Key.Tenant != "city-a" || len(leases.checked) != 0 ||
				!slices.Equal(leases.outcomes, []string{"failed"}) {
				test.Fatalf("acquired=%v checked=%v outcomes=%v", leases.acquired, leases.checked, leases.outcomes)
			}
		})
	})
	test.Run("deadline rolls back timed out work", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			deps, clock, leases := scheduleTestDependencies()
			finished := make(chan error, 1)
			task := scheduleTestTask("regional-summary", "region", func(ctx context.Context, _ Env, _ Tick) error {
				<-ctx.Done()
				finished <- ctx.Err()
				return nil
			})
			startScheduleTestService(test, deps, task)
			synctest.Wait()
			clock.Advance(task.Deadline)
			if err := <-finished; !errors.Is(err, context.DeadlineExceeded) {
				test.Fatalf("invocation ended with %v", err)
			}
			synctest.Wait()
			if len(leases.checked) != 0 || !slices.Equal(leases.outcomes, []string{"failed"}) {
				test.Fatalf("checked=%v outcomes=%v", leases.checked, leases.outcomes)
			}
		})
	})
}

func TestScheduleDeadlineUsesServiceClock(test *testing.T) {
	test.Run("controlled clock advance ends run with deadline exceeded", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			clock := fake.NewControlledClock()
			leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
			deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Cron: map[string]string{"regional-summary": "* * * * *"}},
				Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{}, Schedules: leases}
			finished := make(chan [2]error, 1)
			task := ScheduleTask{Name: "regional-summary", Trigger: "cron", Cron: "regional-summary", Scope: "region", Task: "run",
				Deadline: 10 * time.Second, MaxHold: time.Minute, Run: func(ctx context.Context, _ Env, _ Tick) error {
					child, cancel := context.WithCancel(ctx)
					defer cancel()
					<-ctx.Done()
					<-child.Done()
					finished <- [2]error{ctx.Err(), child.Err()}
					return nil
				}}
			service := startScheduleTestService(test, deps, task)
			synctest.Wait()
			select {
			case <-finished:
				test.Fatal("run ended before controlled clock advanced")
			default:
			}
			clock.Advance(task.Deadline)
			synctest.Wait()
			var errs [2]error
			select {
			case errs = <-finished:
			default:
				test.Fatal("run did not time out on controlled clock")
			}
			if !errors.Is(errs[0], context.DeadlineExceeded) || !errors.Is(errs[1], context.DeadlineExceeded) {
				test.Fatalf("run err=%v, child err=%v, want DeadlineExceeded", errs[0], errs[1])
			}
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			if !slices.Equal(leases.outcomes, []string{"failed"}) {
				test.Fatalf("outcomes = %v, want [failed]", leases.outcomes)
			}
		})
	})

	test.Run("unchanged clock lets run finish without context error", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			clock := fake.NewControlledClock()
			leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
			deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Cron: map[string]string{"regional-summary": "* * * * *"}},
				Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{}, Schedules: leases}
			done := make(chan error, 1)
			task := ScheduleTask{Name: "regional-summary", Trigger: "cron", Cron: "regional-summary", Scope: "region", Task: "run",
				Deadline: time.Millisecond, MaxHold: time.Minute, Run: func(ctx context.Context, _ Env, _ Tick) error {
					done <- ctx.Err()
					return nil
				}}
			service := startScheduleTestService(test, deps, task)
			synctest.Wait()
			select {
			case err := <-done:
				if err != nil {
					test.Fatalf("run context err = %v, want nil", err)
				}
			default:
				test.Fatal("run did not finish")
			}
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			if !slices.Equal(leases.outcomes, []string{"success"}) {
				test.Fatalf("outcomes = %v, want [success]", leases.outcomes)
			}
		})
	})

	test.Run("service stop cancels run with context canceled", func(test *testing.T) {
		synctest.Test(test, func(test *testing.T) {
			clock := fake.NewControlledClock()
			leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
			deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Cron: map[string]string{"regional-summary": "* * * * *"}},
				Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{}, Schedules: leases}
			finished := make(chan [2]error, 1)
			task := ScheduleTask{Name: "regional-summary", Trigger: "cron", Cron: "regional-summary", Scope: "region", Task: "run",
				Deadline: 10 * time.Second, MaxHold: time.Minute, Run: func(ctx context.Context, _ Env, _ Tick) error {
					child, cancel := context.WithCancel(ctx)
					defer cancel()
					<-ctx.Done()
					<-child.Done()
					finished <- [2]error{ctx.Err(), child.Err()}
					return nil
				}}
			service := startScheduleTestService(test, deps, task)
			synctest.Wait()
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			var errs [2]error
			select {
			case errs = <-finished:
			default:
				test.Fatal("run did not cancel on stop")
			}
			if !errors.Is(errs[0], context.Canceled) || !errors.Is(errs[1], context.Canceled) ||
				errors.Is(errs[0], context.DeadlineExceeded) || errors.Is(errs[1], context.DeadlineExceeded) {
				test.Fatalf("run err=%v, child err=%v, want Canceled", errs[0], errs[1])
			}
		})
	})
}

func TestScheduleDispatchRetriesCurrentOccurrence(test *testing.T) {
	for _, first := range []string{"early", "transient", "transaction"} {
		test.Run(first, func(test *testing.T) {
			clock := fake.NewControlledClock()
			leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
			var attempts atomic.Int32
			leases.decide = func(ctx context.Context, key platform.ScheduleKey, at time.Time, minHold, maxHold time.Duration) (platform.TickDecision, error) {
				if attempts.Add(1) == 1 {
					if first == "early" {
						return platform.TickDecision{Outcome: "early"}, nil
					}
					if first == "transaction" {
						return platform.TickDecision{}, platform.ErrRetryTransaction
					}
					return platform.TickDecision{}, platform.ErrUnavailable
				}
				leases.decide = nil
				return leases.Decide(ctx, key, at, minHold, maxHold)
			}
			deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Cron: map[string]string{"retry": "* * * * *"}},
				Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{}, Schedules: leases}
			calls := make(chan struct{}, 2)
			task := scheduleTestTask("retry", "region", func(context.Context, Env, Tick) error { calls <- struct{}{}; return nil })
			service := startScheduleTestService(test, deps, task)
			select {
			case <-calls:
			case <-time.After(3 * time.Second):
				test.Fatal("current occurrence was not retried")
			}
			if attempts.Load() != 2 {
				test.Fatalf("lease decisions = %d, want early/transient then success", attempts.Load())
			}
			select {
			case <-calls:
				test.Fatal("occurrence ran more than once")
			default:
			}
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
		})
	}
}

func TestScheduleDispatchRetriesTenantListing(test *testing.T) {
	clock := fake.NewControlledClock()
	leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
	tenants := &retryScheduleTestTenants{scheduleTestTenants: scheduleTestTenants{"city-a", "city-b"}}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Intervals: map[string]time.Duration{"tenant-list-retry": time.Minute}},
		Clock: clock, Store: scheduleTestStore{}, Tenants: tenants, Schedules: leases}
	calls := make(chan string, 2)
	task := ScheduleTask{Name: "tenant-list-retry", Trigger: "interval", Interval: "tenant-list-retry", Scope: "tenant", Task: "run",
		Deadline: 10 * time.Second, MaxHold: time.Minute, Run: func(_ context.Context, _ Env, tick Tick) error { calls <- tick.Tenant; return nil }}
	service := startScheduleTestService(test, deps, task)
	seen := map[string]int{}
	for range 2 {
		select {
		case tenant := <-calls:
			seen[tenant]++
		case <-time.After(3 * time.Second):
			test.Fatal("tenant-list failure lost the current occurrence")
		}
	}
	if tenants.attempts.Load() != 2 || seen["city-a"] != 1 || seen["city-b"] != 1 {
		test.Fatalf("list attempts=%d, city runs=%v", tenants.attempts.Load(), seen)
	}
	if err := service.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
}

func TestScheduleDispatchLogsOnlyNonCanceledCityEnumeration(test *testing.T) {
	for _, fixture := range []struct {
		name string
		err  error
		want int
	}{{name: "stop"}, {name: "directory error", err: errors.New("city directory failed"), want: 1}} {
		test.Run(fixture.name, func(test *testing.T) {
			synctest.Test(test, func(test *testing.T) {
				deps, _, _ := scheduleTestDependencies()
				logger := &fake.Logger{}
				deps.Logger = logger
				entered := make(chan struct{})
				deps.Tenants = scheduleListFunc(func(ctx context.Context, _ string, _ int) ([]string, error) {
					close(entered)
					if fixture.err != nil {
						return nil, fixture.err
					}
					<-ctx.Done()
					return nil, ctx.Err()
				})
				task := scheduleTestTask("tenant-summary", "tenant", func(context.Context, Env, Tick) error { return nil })
				service := startScheduleTestService(test, deps, task)
				synctest.Wait()
				select {
				case <-entered:
				default:
					test.Fatal("city enumeration did not start")
				}
				if err := service.Stop(test.Context()); err != nil {
					test.Fatal(err)
				}
				count := 0
				for _, line := range logger.Lines {
					if line.Event == "schedule.failed" && line.Fields["reason"] == "city enumeration" {
						count++
					}
				}
				if count != fixture.want {
					test.Fatalf("city enumeration failure logs = %d, want %d", count, fixture.want)
				}
			})
		})
	}
}

func TestScheduleDispatchLogsAnOccurrenceWithoutCities(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		deps, clock, _ := scheduleTestDependencies()
		logger := &fake.Logger{}
		deps.Logger = logger
		var listings atomic.Int32
		deps.Tenants = scheduleListFunc(func(context.Context, string, int) ([]string, error) {
			listings.Add(1)
			return nil, platform.ErrUnavailable
		})
		service := startScheduleTestService(test, deps, scheduleTestTask("tenant-summary", "tenant", func(context.Context, Env, Tick) error { return nil }))
		synctest.Wait()
		if listings.Load() != 1 || len(logger.Lines) != 0 {
			test.Fatalf("before the next occurrence, listings = %d, log lines = %v, want one listing and no line", listings.Load(), logger.Lines)
		}
		clock.Advance(time.Minute)
		synctest.Wait()
		if len(logger.Lines) != 1 || logger.Lines[0].Event != "schedule.failed" || logger.Lines[0].Fields["reason"] != "city enumeration" {
			test.Errorf("log lines of an occurrence without cities = %v, want one city enumeration failure", logger.Lines)
		}
		if err := service.Stop(test.Context()); err != nil {
			test.Fatal(err)
		}
		if len(logger.Lines) != 1 {
			test.Errorf("log lines after the stop = %v, want no new line", logger.Lines)
		}
	})
}

func TestScheduleStartRefusesMinimumHoldAtOrAboveInterval(test *testing.T) {
	const interval = 30 * time.Second
	for _, hold := range []time.Duration{interval, interval + time.Second} {
		test.Run(hold.String(), func(test *testing.T) {
			deps, _, _ := scheduleTestDependencies()
			task := scheduleTestTask("regional-summary", "region", func(context.Context, Env, Tick) error { return nil })
			task.Trigger, task.Interval, task.MinHold = "interval", task.Name, hold
			deps.Intervals = map[string]time.Duration{task.Interval: interval}
			service, err := Build(deps, func(runtime *Runtime, service *Service) error {
				return RegisterSchedule(runtime, service, task)
			})
			if err != nil {
				test.Fatal(err)
			}
			test.Cleanup(func() {
				if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
					test.Error(err)
				}
			})
			if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), task.Name) ||
				!strings.Contains(err.Error(), "lock.min") || !strings.Contains(err.Error(), "interval "+interval.String()) {
				test.Fatalf("start with lock.min %s and interval %s returned %v", hold, interval, err)
			}
		})
	}
}

func TestRefreshStopsOnLeaseLoss(test *testing.T) {
	deps, _, _ := scheduleTestDependencies()
	runtime, service := New(deps), &Service{}
	task := scheduleTestTask("refresh-driver-groups", "tenant", nil)
	var cursors, reconciled []string
	err := RegisterRefresh(runtime, service, task, 2,
		func(_ context.Context, _ Services, _ Tick, request PageRequest) (Page[string], error) {
			cursors = append(cursors, request.Cursor)
			if request.Cursor == "" {
				return Page[string]{Items: []string{"resident", "visitor"}, Next: "page-2"}, nil
			}
			return Page[string]{Items: []string{"staff", "delivery"}}, nil
		}, func(_ context.Context, _ Env, item string, _ Tick) error {
			reconciled = append(reconciled, item)
			if item == "resident" {
				return platform.ErrLeaseLost
			}
			return nil
		})
	if err != nil {
		test.Fatal(err)
	}
	ctx := test.Context()
	lease := platform.Lease{Key: platform.ScheduleKey{Tenant: "lisbon", Name: task.Name}}
	worked, err := service.schedules[0].refresh(ctx, ctx, Services{}, Tick{Tenant: lease.Key.Tenant}, lease)
	if worked || !errors.Is(err, platform.ErrLeaseLost) || !slices.Equal(cursors, []string{""}) || !slices.Equal(reconciled, []string{"resident"}) {
		test.Fatalf("refresh worked=%t err=%v fetched cursors=%q reconciled=%v, want lease loss on resident and no further work", worked, err, cursors, reconciled)
	}
}

func TestSlowCityDoesNotExtendLaterCityRetryDeadline(test *testing.T) {
	clock := fake.NewControlledClock()
	leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
	var laterAttempts atomic.Int32
	leases.decide = func(ctx context.Context, key platform.ScheduleKey, at time.Time, minHold, maxHold time.Duration) (platform.TickDecision, error) {
		if key.Tenant == "city-b" && laterAttempts.Add(1) == 1 {
			return platform.TickDecision{}, platform.ErrUnavailable
		}
		leases.mutex.Lock()
		defer leases.mutex.Unlock()
		leases.watermarks[key] = at
		lease := platform.Lease{Key: key, ScheduledAt: at, Token: int64(len(leases.acquired) + 1), AcquiredAt: clock.Now(), Until: clock.Now().Add(time.Minute)}
		leases.acquired = append(leases.acquired, lease)
		return platform.TickDecision{Acquired: true, Lease: lease}, nil
	}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Intervals: map[string]time.Duration{"retry-boundary": 30 * time.Second}},
		Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{"city-a", "city-b"}, Schedules: leases}
	task := ScheduleTask{Name: "retry-boundary", Trigger: "interval", Interval: "retry-boundary", Scope: "tenant", Task: "run",
		Deadline: time.Minute, MaxHold: time.Minute, Run: func(_ context.Context, _ Env, tick Tick) error {
			if tick.Tenant == "city-a" {
				clock.Advance(35 * time.Second)
			}
			return nil
		}}
	resolved, err := resolveSchedules(deps, []ScheduleTask{task})
	if err != nil {
		test.Fatal(err)
	}
	worker := newScheduleWorker(New(deps), resolved[0])
	dispatched := make(chan struct{})
	go func() { worker.dispatch(context.Background(), clock.Now()); close(dispatched) }()
	select {
	case <-dispatched:
	case <-time.After(time.Second):
		clock.Advance(25 * time.Second)
		select {
		case <-dispatched:
		case <-time.After(time.Second):
			test.Fatal("dispatch did not finish")
		}
	}
	if attempts := laterAttempts.Load(); attempts != 1 {
		test.Fatalf("later city lease attempts = %d, want one before the next interval", attempts)
	}
}

func scheduleTestDependencies() (platform.Dependencies, *fake.Clock, *scheduleTestLeases) {
	clock := fake.NewControlledClock()
	leases := &scheduleTestLeases{clock: clock, watermarks: make(map[platform.ScheduleKey]time.Time)}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE", Cron: map[string]string{
		"tenant-summary": "* * * * *", "regional-summary": "* * * * *",
	}}, Clock: clock, Store: scheduleTestStore{}, Tenants: scheduleTestTenants{"city-a", "city-b"}, Schedules: leases}
	return deps, clock, leases
}

func scheduleTestTask(name, scope string, run func(context.Context, Env, Tick) error) ScheduleTask {
	return ScheduleTask{Name: name, Trigger: "cron", Cron: name, Scope: scope, Task: "run", Deadline: 10 * time.Second, MaxHold: time.Minute, Run: run}
}

func startScheduleTestService(test *testing.T, deps platform.Dependencies, tasks ...ScheduleTask) Service {
	test.Helper()
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		for _, task := range tasks {
			if err := RegisterSchedule(runtime, service, task); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return service
}

func sortedOutcomes(leases *scheduleTestLeases) []string {
	outcomes := slices.Clone(leases.outcomes)
	slices.Sort(outcomes)
	return outcomes
}

func TestStartupConverges(test *testing.T) {
	var mutex sync.Mutex
	definitions := map[string]string{"edited-template": "operator edit"}
	ensure := func(_ context.Context, _ Services, _ Tick) error {
		mutex.Lock()
		defer mutex.Unlock()
		if current, ok := definitions["pilot-layer"]; ok {
			if current != "default" {
				return platform.ErrConflict
			}
			return nil
		}
		definitions["pilot-layer"] = "default"
		return nil
	}
	mount := func(runtime *Runtime, service *Service) error {
		return RegisterSchedule(runtime, service, ScheduleTask{Name: "ensure-pilot-layers", Trigger: "startup", Scope: "region", Task: "ensure", Deadline: time.Minute, Ensure: ensure})
	}
	deps := platform.Dependencies{Deployment: platform.Deployment{Region: "DE"}, Clock: fake.NewClock()}
	for range 2 {
		service, err := Build(deps, mount)
		if err != nil {
			test.Fatal(err)
		}
		if err := service.Start(context.Background()); err != nil {
			test.Fatal(err)
		}
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/", nil))
		if response.Code != 404 {
			test.Fatalf("handler became ready with status %d", response.Code)
		}
		if err := service.Stop(context.Background()); err != nil {
			test.Fatal(err)
		}
	}
	if definitions["pilot-layer"] != "default" || definitions["edited-template"] != "operator edit" {
		test.Fatalf("startup changed definitions: %#v", definitions)
	}
	bad := func(context.Context, Services, Tick) error { return errors.New("incompatible definition") }
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return RegisterSchedule(runtime, service, ScheduleTask{Name: "bad", Trigger: "startup", Scope: "region", Task: "ensure", Deadline: time.Minute, Ensure: bad})
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(context.Background()); err == nil {
		test.Fatal("incompatible definition did not fail start")
	}
}

func TestEnabledScheduleRejectsMissingServiceBeforeReadiness(test *testing.T) {
	called := false
	service, err := Build(platform.Dependencies{Clock: fake.NewClock()}, func(runtime *Runtime, service *Service) error {
		service.mux.HandleFunc("GET /ready", func(http.ResponseWriter, *http.Request) {})
		return RegisterSchedule(runtime, service, ScheduleTask{Name: "ensure", Trigger: "startup", Scope: "region", Task: "ensure", Deadline: time.Minute,
			Requires: []string{"driver-schema"}, Ensure: func(context.Context, Services, Tick) error { called = true; return nil }})
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), `requires outside service "driver-schema"`) {
		test.Fatalf("start error = %v", err)
	}
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/ready", nil))
	if response.Code != http.StatusNotFound || called {
		test.Fatalf("status=%d ensureCalled=%t", response.Code, called)
	}
}
