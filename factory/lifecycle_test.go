package factory_test

import (
	"context"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/service"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

func TestEveryKindCompilesAgainstOneDependencySet(test *testing.T) {
	type (
		Input       struct{ ID string }
		Output      struct{ ID string }
		Row         struct{ ID string }
		Event       struct{ ID string }
		View        struct{ Version int }
		Item        = Row
		Observation struct{ Active bool }
		Dataset     []Row
		State       struct{ Key string }
		Result      struct{ Count int }
		Callback    struct{ Count int }
	)

	// HTTP: list, ask, restriction, audit, upload and download.
	var (
		_ func(caller platform.Identity, input Input) store.Filter
		_ func(row Row) Output
		_ func(ctx context.Context, services factory.Services, input Input) (Output, error)
		_ func(flags factory.Flags, input Input) error
		_ func(input Input, output Output) factory.Change
		_ func(file factory.File, input *Input) error
		_ func(output Output) (factory.Download, error)
	)

	// Saga uses the existing begin, step, undo and finish contracts.
	var (
		_ func(input Input) error
		_ func(caller platform.Identity, input Input) error
		_ func(input Input) any
		_ func(caller platform.Identity, input Input) State
		_ func(ctx context.Context, services factory.Services, key string, state *State) error
		_ func(ctx context.Context, services factory.Services, key string, state State) error
		_ func(ctx context.Context, env factory.Env, id string, state State) (Output, error)
	)

	// Consumer: payload tenant, once and latest modes.
	var (
		_ func(event Event) (string, error)
		_ func(event Event) string
		_ func(ctx context.Context, env factory.Env, event Event) error
		_ func(event Event) (string, time.Time)
	)

	// Projection: payload tenant and the existing order and project contracts.
	var (
		_ func(event Event) (string, error)
		_ func(event Event) (string, int64)
		_ func(view View, event Event) (View, error)
	)

	// Schedule: run, ensure, sweep, poll, refresh and export.
	var (
		_ func(ctx context.Context, env factory.Env, tick factory.Tick) error
		_ func(ctx context.Context, services factory.Services, tick factory.Tick) error
		_ func(tick factory.Tick) store.Filter
		_ func(ctx context.Context, env factory.Env, item Item, tick factory.Tick) error
		_ func(ctx context.Context, services factory.Services, item Item, tick factory.Tick) (Observation, error)
		_ func(ctx context.Context, env factory.Env, item Item, observation Observation, tick factory.Tick) error
		_ func(ctx context.Context, services factory.Services, tick factory.Tick, page factory.PageRequest) (factory.Page[Observation], error)
		_ func(ctx context.Context, env factory.Env, observation Observation, tick factory.Tick) error
		_ func(ctx context.Context, env factory.ReadEnv, tick factory.Tick) (Dataset, error)
	)

	// Flow: poll, callback, event and review.
	var (
		_ func(ctx context.Context, env factory.Env, id string, input Input) (State, error)
		_ func(ctx context.Context, services factory.Services, key string, state *State) error
		_ func(ctx context.Context, services factory.Services, state State) (factory.PollOutcome[Result], error)
		_ func(ctx context.Context, env factory.Env, state State, callback Callback) (Result, error)
		_ func(event Event) string
		_ func(ctx context.Context, env factory.Env, state State, event Event) (Result, error)
		_ func(ctx context.Context, env factory.Env, state State, result Result) error // Apply
		_ func(ctx context.Context, env factory.Env, state State, result Result) error // Discard
	)

	dependencies := platform.Dependencies{
		Deployment:    platform.Deployment{Region: "de", Environment: platform.EnvTest},
		Config:        nil,
		Clock:         fake.NewClock(),
		Store:         nil,
		Tenants:       nil,
		Tokens:        fake.Tokens{},
		Queue:         nil,
		Logger:        &fake.Logger{},
		Partners:      nil,
		PushProtocols: map[string]platform.PushProtocol{},
		Flags:         nil,
		Meter:         nil,
		Credentials:   nil,
		Files:         nil,
		Schedules:     nil,
		Publications:  nil,
		Jobs:          nil,
		Operations:    nil,
		Sinks:         nil,
		Deliveries:    nil,
	}

	var instance factory.Service
	instance, err := service.NewService(dependencies)
	if err != nil {
		test.Fatal(err)
	}
	if instance.HTTP == nil || instance.Subscriptions == nil || instance.Start == nil || instance.Stop == nil {
		test.Fatal("the generated constructor returned an incomplete service")
	}
}
