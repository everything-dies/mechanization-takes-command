package factory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// ScheduleTask is the generated runtime configuration for one schedule declaration.
type ScheduleTask struct {
	Name, Trigger, Cron, Interval, Scope, Task string
	Deadline, MinHold, MaxHold                 time.Duration
	RegionSwitch                               bool
	Shared                                     []string
	Flags                                      []string
	Policies                                   map[string]Policy
	Requires                                   []string
	AuditSettings                              AuditSettings
	Transient                                  Transient
	Run                                        func(context.Context, Env, Tick) error
	Ensure                                     func(context.Context, Services, Tick) error
	sweep                                      func(context.Context, context.Context, Env, Tick, platform.Lease) (bool, error)
	poll                                       func(context.Context, context.Context, Env, Tick, platform.Lease) (bool, error)
	refresh                                    func(context.Context, context.Context, Services, Tick, platform.Lease) (bool, error)
	age                                        time.Duration
	latest, next                               func(time.Time) (time.Time, error)
	flow                                       string
}

// RegisterSchedule connects one declared schedule to the service lifecycle.
func RegisterSchedule(_ *Runtime, service *Service, task ScheduleTask) error {
	if task.Name == "" || task.Deadline <= 0 || (task.Scope != "tenant" && task.Scope != "region") {
		return errors.New("invalid schedule task")
	}
	if task.Task == "ensure" && (task.Trigger != "startup" || task.Ensure == nil) {
		return errors.New("invalid startup ensure task")
	}
	if task.Task == "run" && task.Run == nil {
		return errors.New("schedule run is missing")
	}
	if task.Task != "run" && task.Task != "ensure" && task.Task != "sweep" && task.Task != "poll" && task.Task != "refresh" {
		return errors.New("unknown schedule task")
	}
	if task.Task == "sweep" && (task.sweep == nil || task.Scope != "tenant" || task.Trigger == "startup") {
		return errors.New("sweep requires a recurring city schedule and typed table")
	}
	if task.Task == "poll" && (task.poll == nil || task.Scope != "tenant" || task.Trigger == "startup") {
		return errors.New("poll requires a recurring city schedule and typed table")
	}
	if task.Task == "refresh" && (task.refresh == nil || task.Scope != "tenant" || task.Trigger == "startup") {
		return errors.New("refresh requires a recurring city schedule")
	}
	if task.Trigger != "startup" && (task.MinHold < 0 || task.MaxHold <= 0 || task.MinHold >= task.MaxHold || task.Deadline >= task.MaxHold) {
		return errors.New("invalid recurring schedule lease")
	}
	for _, registered := range service.schedules {
		if registered.Name == task.Name {
			return fmt.Errorf("schedule %q is declared more than once", task.Name)
		}
	}
	service.schedules = append(service.schedules, task)
	return nil
}

func resolveSchedules(deps platform.Dependencies, tasks []ScheduleTask) ([]ScheduleTask, error) {
	resolved := make([]ScheduleTask, 0, len(tasks))
	for _, task := range tasks {
		if task.RegionSwitch && (deps.Config == nil || !deps.Config.FeatureEnabled(task.Name)) {
			continue
		}
		switch task.Trigger {
		case "cron":
			occurrences, enabled, err := Cron(deps.Deployment, task.Cron, true)
			if err != nil {
				return nil, fmt.Errorf("schedule %q: %w", task.Name, err)
			}
			if !enabled {
				continue
			}
			cron := occurrences.(cronOccurrences)
			task.latest, task.next = cron.Latest, cron.Next
		case "interval":
			interval, _, err := Interval(deps.Deployment, task.Interval, true)
			if err != nil {
				return nil, fmt.Errorf("schedule %q: %w", task.Name, err)
			}
			if task.MinHold >= interval {
				return nil, fmt.Errorf("schedule %q: lock.min %s must be shorter than interval %s", task.Name, task.MinHold, interval)
			}
			if task.flow != "" {
				task.Deadline = min(task.Deadline, interval)
				task.MaxHold = 2 * task.Deadline
			}
			task.latest = func(at time.Time) (time.Time, error) { return IntervalOccurrence(at, interval) }
			task.next = func(at time.Time) (time.Time, error) { return at.UTC().Truncate(interval).Add(interval), nil }
		case "startup":
		default:
			return nil, fmt.Errorf("schedule %q has an unknown trigger", task.Name)
		}
		switch {
		case deps.Clock == nil:
			return nil, fmt.Errorf("schedule %q requires a platform clock", task.Name)
		case task.Scope == "tenant" && deps.Tenants == nil:
			return nil, fmt.Errorf("schedule %q requires a city directory", task.Name)
		case task.Task != "ensure" && deps.Store == nil:
			return nil, fmt.Errorf("schedule %q requires a transactional store", task.Name)
		case task.Trigger != "startup" && (deps.Schedules == nil || deps.Region == ""):
			return nil, fmt.Errorf("schedule %q requires a region and schedule store", task.Name)
		}
		if task.Task == "ensure" && task.AuditSettings.Action != "" {
			if _, ok := deps.Store.(platform.EnsureIntentStore); !ok || deps.Region == "" {
				return nil, fmt.Errorf("schedule %q requires a region and ensure intent store", task.Name)
			}
		}
		resolved = append(resolved, task)
	}
	slices.SortFunc(resolved, func(left, right ScheduleTask) int { return strings.Compare(left.Name, right.Name) })
	return resolved, nil
}

func runStartupTasks(ctx context.Context, deps platform.Dependencies, runtime *Runtime, tasks []ScheduleTask) error {
	for _, task := range tasks {
		if task.Trigger != "startup" {
			continue
		}
		startedAt := deps.Clock.Now().UTC()
		tick := Tick{Region: deps.Region, ScheduledAt: startedAt, StartedAt: startedAt}
		tenants, err := scheduledTenants(ctx, deps, task.Scope)
		if err != nil {
			return fmt.Errorf("startup schedule %s: %w", task.Name, err)
		}
		for _, tenant := range tenants {
			tick.Tenant, tick.Key = tenant, fmt.Sprintf("%s/%s/%s", task.Name, deps.Region, tenant)
			invocation, cancel := context.WithTimeout(ctx, task.Deadline)
			scope := featureScope{name: task.Name, regional: task.Scope == "region", shared: task.Shared}
			invocation = runtime.metricContext(platform.WithTrace(invocation, NewID()), scope)
			started := time.Now()
			services := scheduleServices(runtime, task)
			var err error
			if task.Task == "ensure" {
				if task.AuditSettings.Action != "" {
					intent := platform.EnsureIntent{Region: deps.Region, Tenant: tenant, Feature: task.Name, Action: task.AuditSettings.Action}
					store := deps.Store.(platform.EnsureIntentStore)
					invocation = context.WithValue(invocation, ensureIntentKey{}, ensureIntentRecorder{runtime, store, intent})
				}
				err = task.Ensure(invocation, services, tick)
			} else {
				for range 3 {
					if err = invocation.Err(); err != nil {
						break
					}
					err = runtime.transaction(invocation, tenant, func(tx *traced) error {
						env := Env{Tx: tx, Services: services, Caller: platform.Identity{Tenant: tenant}, Flags: runtime.flags(invocation, tenant, task.Flags)}
						return task.Run(invocation, env, tick)
					})
					if !errors.Is(err, platform.ErrConflict) {
						break
					}
				}
			}
			if err == nil {
				err = invocation.Err()
			}
			runtime.recordUnit(invocation, started, "job", jobOutcome(err, false))
			cancel()
			if err != nil {
				return fmt.Errorf("startup schedule %s: %w", task.Name, err)
			}
		}
	}
	return nil
}

func scheduledTenants(ctx context.Context, deps platform.Dependencies, scope string) ([]string, error) {
	if scope == "region" {
		return []string{""}, nil
	}
	if deps.Tenants == nil {
		return nil, errors.New("tenant-scoped schedule requires a city directory")
	}
	var tenants []string
	for after := ""; ; {
		page, err := deps.Tenants.List(ctx, after, 1000)
		if err != nil {
			return nil, err
		}
		for _, tenant := range page {
			if !validTenant(tenant) || tenant <= after {
				return nil, errors.New("city directory returned an invalid or unordered city")
			}
			after = tenant
		}
		tenants = append(tenants, page...)
		if len(page) < 1000 {
			return tenants, nil
		}
	}
}

func scheduleServices(runtime *Runtime, task ScheduleTask) Services {
	services := runtime.Services.WithPolicies(task.Policies).WithTransient(task.Transient)
	services.Clock, services.Logger = runtime.Deps.Clock, runtime.Deps.Logger
	return services
}
