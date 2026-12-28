package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"slices"
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func (source SweepSource) name() string { return strings.ReplaceAll(source.Row, "-", "_") }

func (feature *Feature) sweepProblems(fields, shared []string) []string {
	var problems []string
	if feature.Scope != "tenant" {
		problems = append(problems, "a sweep requires tenant scope")
	}
	if feature.PageSize > platform.MaxSweepPageSize {
		problems = append(problems, fmt.Sprintf("pageSize must not exceed %d", platform.MaxSweepPageSize))
	}
	if feature.Age != "" || slices.Contains(fields, "age") {
		if age, err := time.ParseDuration(feature.Age); err != nil || age <= 0 {
			problems = append(problems, "age must be a positive duration")
		}
	}
	if feature.Source != nil && slices.Contains(shared, feature.Source.name()) {
		problems = append(problems, "a sweep source must be a city table")
	}
	return problems
}

func (feature *Feature) checkSweepSource(root string) error {
	if feature.Task != "sweep" && feature.Task != "poll" {
		return nil
	}
	if feature.Source == nil || feature.Source.Row == "" {
		return fmt.Errorf("%s task requires source.row", feature.Task)
	}
	name := feature.Source.name()
	if err := checkTableHandle(root, "source.row", name); err != nil {
		return err
	}
	if feature.Task == "poll" {
		columns, err := tableColumns(root, "source.row", name)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(columns, func(column catalogColumn) bool { return column.Name == "generation" }) {
			return fmt.Errorf("source.row %q requires a generation column for poll", name)
		}
	}
	return nil
}

func (feature *Feature) checkSweepItem(item *ast.TypeSpec) string {
	if (feature.Task != "sweep" && feature.Task != "poll") || item == nil {
		return ""
	}
	_, model := tableNames(feature.Source.name())
	if !item.Assign.IsValid() || item.TypeParams != nil || types.ExprString(item.Type) != "tables."+model {
		return "Declare the sweep row as: type Item = tables." + model
	}
	return ""
}

func (feature *Feature) scheduleWiring(present map[string]bool) string {
	lock := ScheduleLock{}
	if feature.Lock != nil {
		lock = *feature.Lock
	}
	settings := fmt.Sprintf("factory.ScheduleTask{\nName: %q, Trigger: %q, Cron: %q, Interval: %q, Scope: %q, Task: %q,\nDeadline: %s, MinHold: %s, MaxHold: %s, RegionSwitch: %t,\nShared: %s, Flags: %s,\n",
		feature.name, feature.Trigger, feature.Cron, feature.Interval, feature.Scope, feature.Task,
		duration(feature.Deadline), duration(lock.Min), duration(lock.Max), feature.RegionSwitch,
		stringList(feature.Shared, "string"), stringList(feature.Flags, "string"))
	if len(feature.Calls) != 0 {
		names := make([]string, 0, len(feature.Calls))
		for name := range feature.Calls {
			names = append(names, name)
		}
		slices.Sort(names)
		settings += "Requires: " + stringList(names, "string") + ",\n"
	}
	run, reconcile := "Run", "Reconcile"
	if present["Audit"] {
		wrap := func(work, params, args string) string {
			return fmt.Sprintf(`func(ctx context.Context, env factory.Env, %s) error {
				if err := %s(ctx, env, %s); err != nil { return err }
				return (%s).Record(env, %q, Audit(%s))
			}`, params, work, args, feature.auditSettings(), feature.name, args)
		}
		switch feature.Task {
		case "run":
			run = wrap("Run", "tick factory.Tick", "tick")
		case "sweep":
			reconcile = wrap("Reconcile", "item Item, tick factory.Tick", "item, tick")
		case "poll":
			reconcile = wrap("Reconcile", "item Item, observation Observation, tick factory.Tick", "item, observation, tick")
		case "refresh":
			reconcile = wrap("Reconcile", "observation Observation, tick factory.Tick", "observation, tick")
		}
	}
	switch feature.Task {
	case "run":
		settings += "Run: " + run + ",\n"
	case "ensure":
		settings += "Ensure: func(ctx context.Context, tick factory.Tick) error { return Ensure(ctx, services, tick) },\n" + feature.auditWiring(nil)
	case "sweep":
		handle, _ := tableNames(feature.Source.name())
		return fmt.Sprintf("return factory.RegisterSweep(runtime, service, %s}, tables.%s, %d, %s, Select, %s)\n",
			settings, handle, feature.PageSize, duration(feature.Age), reconcile)
	case "poll":
		handle, _ := tableNames(feature.Source.name())
		return fmt.Sprintf("return factory.RegisterPoll(runtime, service, %s}, tables.%s, %d, func(row Item) string { return fmt.Sprint(row.Version, \":\", row.Generation) }, Select, func(ctx context.Context, item Item, tick factory.Tick) (Observation, error) { return Observe(ctx, services, item, tick) }, %s)\n",
			settings, handle, feature.PageSize, reconcile)
	case "refresh":
		return fmt.Sprintf("return factory.RegisterRefresh(runtime, service, %s}, %d, func(ctx context.Context, tick factory.Tick, page factory.PageRequest) (factory.Page[Observation], error) { return Fetch(ctx, services, tick, page) }, %s)\n", settings, feature.PageSize, reconcile)
	}
	return "return factory.RegisterSchedule(runtime, service, " + settings + "})\n"
}
