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

func (source SweepSource) name() string { return strings.ReplaceAll(source.Table, "-", "_") }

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
	if feature.Task != "sweep" && feature.Task != "poll" && feature.Task != "refresh" {
		return nil
	}
	return checkTableHandle(root, "source.table", feature.Source.name())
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
	settings += policies(feature.Calls)
	if present["Transient"] {
		settings += "Transient: Transient,\n"
	}
	switch feature.Task {
	case "run":
		settings += "Run: Run,\n"
	case "ensure":
		settings += "Ensure: Ensure,\n"
	case "sweep":
		handle, _ := tableNames(feature.Source.name())
		return fmt.Sprintf("return factory.RegisterSweep(runtime, service, %s}, tables.%s, %d, %s, Select, Reconcile)\n",
			settings, handle, feature.PageSize, duration(feature.Age))
	case "poll":
		handle, _ := tableNames(feature.Source.name())
		return fmt.Sprintf("return factory.RegisterPoll(runtime, service, %s}, tables.%s, %d, func(row Item) int64 { return row.Version }, Select, Observe, Reconcile)\n",
			settings, handle, feature.PageSize)
	case "refresh":
		return fmt.Sprintf("return factory.RegisterRefresh(runtime, service, %s}, %d, Fetch, Reconcile)\n", settings, feature.PageSize)
	}
	return "return factory.RegisterSchedule(runtime, service, " + settings + "})\n"
}
