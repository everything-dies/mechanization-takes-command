package factory_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/callback"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/consume"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/ensure"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/event"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/poll"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/project"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/read"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/refresh"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/reserve"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/review"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/seed"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/features/sweep"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/service"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/blobfiles"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/riverqueue/river"
)

func TestEveryKindCompilesAgainstOneDependencySet(test *testing.T) {
	type Dataset []struct{ ID string }

	// Check the signature of one concrete implementation of each available kind.
	var (
		_ = factory.Endpoint[read.Input, read.Resource, read.Output]{Steps: read.Steps}
		_ = factory.SagaEndpoint[reserve.Input, reserve.State, reserve.Output]{Finish: reserve.Finish}
		_ = factory.Subscriber[consume.Event]{Handle: consume.Handle}
		_ = factory.Projection[project.Event, project.View]{Project: project.Project}
	)

	// Schedule: run, ensure, sweep, poll, refresh and export.
	var (
		_ = factory.ScheduleTask{Run: seed.Run}
		_ = struct {
			Ensure func(context.Context, app.Services, factory.Tick) error
		}{Ensure: ensure.Ensure}

		_ = struct {
			Select    func(factory.Tick) store.Filter[sweep.Item]
			Reconcile func(context.Context, factory.Env, sweep.Item, factory.Tick) error
		}{Select: sweep.Select, Reconcile: sweep.Reconcile}
		_ = struct {
			Select    func(factory.Tick) store.Filter[poll.Item]
			Observe   func(context.Context, app.Services, poll.Item, factory.Tick) (poll.Observation, error)
			Reconcile func(context.Context, factory.Env, poll.Item, poll.Observation, factory.Tick) error
		}{Select: poll.Select, Observe: poll.Observe, Reconcile: poll.Reconcile}
		_ = struct {
			Fetch     func(context.Context, app.Services, factory.Tick, factory.PageRequest) (factory.Page[refresh.Observation], error)
			Reconcile func(context.Context, factory.Env, refresh.Observation, factory.Tick) error
		}{Fetch: refresh.Fetch, Reconcile: refresh.Reconcile}
		_ func(context.Context, factory.ReadEnv, factory.Tick) (Dataset, error)
	)

	// Flow: poll, callback, event and review.
	var (
		_ = struct {
			Dispatch func(context.Context, app.Services, string, *review.State) error
			Poll     func(context.Context, app.Services, review.State) (factory.PollOutcome[review.Result], error)
		}{Dispatch: review.Dispatch, Poll: review.Poll}
		_ = struct {
			Dispatch func(context.Context, app.Services, string, *callback.State) error
		}{Dispatch: callback.Dispatch}

		_ = factory.FlowEndpoint[review.Input, review.State, review.Result]{
			Begin: review.Begin,
			Apply: review.Apply, Discard: review.Discard,
		}
		_ = factory.FlowEndpoint[callback.Input, callback.State, callback.Result]{
			Begin: callback.Begin, CompleteFile: callback.Complete,
		}
		_ = factory.FlowEndpoint[event.Input, event.State, event.Result]{
			Begin: event.Begin,
			Event: factory.DecodeFlowEvent[event.State, event.Event, event.Result](
				event.Correlate, event.Complete),
		}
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

type lifecycleStore struct {
	platform.Store
	check   func() error
	recover func() error
}

func (store lifecycleStore) CheckSessionMode(context.Context) error { return store.check() }

func (store lifecycleStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if options.Tenant == platform.EveryTenant {
			if err := store.recover(); err != nil {
				return err
			}
		}
		return work(tx)
	})
}

type lifecycleJobs struct {
	platform.TrackedJobs
	start            func(context.Context) error
	stop             func() error
	attemptCleanup   func() error
	signatureCleanup func() error
	retainDiscarded  func(time.Duration) error
}

func (jobs lifecycleJobs) Start(ctx context.Context) error        { return jobs.start(ctx) }
func (jobs lifecycleJobs) Stop(context.Context) error             { return jobs.stop() }
func (jobs lifecycleJobs) RegisterPushAttemptCleanup() error      { return jobs.attemptCleanup() }
func (jobs lifecycleJobs) RegisterPartnerSignatureCleanup() error { return jobs.signatureCleanup() }
func (jobs lifecycleJobs) RetainDiscarded(retention time.Duration) error {
	return jobs.retainDiscarded(retention)
}

func buildLifecycleService(test *testing.T, dependencies platform.Dependencies, process func(), consume func()) factory.Service {
	test.Helper()
	dependencies.Logger = &fake.Logger{}
	dependencies.Tokens = fake.Tokens{"member": {Tenant: "acme"}}
	dependencies.Queue = &fake.Queue{Topics: map[string]bool{"events": true}}
	instance, err := factory.Build(dependencies, func(runtime *factory.Runtime, instance *factory.Service) error {
		_, err := factory.Register(runtime, factory.Saga[struct{}]{
			Name: "recoverable", Deadline: time.Second,
			Steps: []factory.Step[struct{}]{{Name: "prepare", Do: func(context.Context, *struct{}) error { return nil }}},
			Finish: func(context.Context, platform.Tx, string, struct{}) (int, any, error) {
				return http.StatusCreated, nil, nil
			},
		})
		if err != nil {
			return err
		}
		if err := factory.Subscribe(runtime, instance, factory.Subscriber[struct{}]{
			Name: "consumer", Topic: "events",
			Identify: func(struct{}) string { return "event" },
			Handle: func(context.Context, factory.Env, struct{}) error {
				consume()
				return nil
			},
		}); err != nil {
			return err
		}
		return factory.Serve(runtime, instance, factory.Endpoint[struct{}, struct{}, struct{}]{
			Name: "background", Route: "POST /background",
			Validate:  func(struct{}) error { return nil },
			Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Capacity:  &factory.Capacity{Waiting: 1, Workers: 1},
			Process: func(context.Context, factory.Env, struct{}) error {
				process()
				return nil
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	return instance
}

func submitBackground(ctx context.Context, instance factory.Service) int {
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/background", nil)
	request.Header.Set("Authorization", "Bearer member")
	reply := httptest.NewRecorder()
	instance.HTTP.ServeHTTP(reply, request)
	return reply.Code
}

func TestServiceLifecycle(test *testing.T) {
	unexpected := func() { panic("unexpected contract call") }
	success := func() error { return nil }
	unexpectedCheck := func() error { panic("unexpected start or stop action") }

	test.Run("constructors do no work", func(test *testing.T) {
		store := lifecycleStore{check: unexpectedCheck, recover: unexpectedCheck}
		jobs := lifecycleJobs{start: func(context.Context) error { return unexpectedCheck() }, stop: unexpectedCheck}
		dependencies := platform.Dependencies{Store: store, Jobs: jobs}
		generated, err := service.NewService(dependencies)
		if err != nil {
			test.Fatal(err)
		}
		if generated.HTTP == nil || generated.Start == nil || generated.Stop == nil {
			test.Fatal("NewService did not construct a service")
		}
		instance := buildLifecycleService(test, dependencies, unexpected, unexpected)
		if instance.Subscriptions["events"].Handler == nil {
			test.Fatal("Build did not expose the consumer for the host")
		}
		if status := submitBackground(test.Context(), instance); status == http.StatusAccepted {
			test.Fatal("Build started accepting background work")
		}
	})

	test.Run("session check and recovery precede jobs and worker admission", func(test *testing.T) {
		var actions []string
		jobsStarting := make(chan struct{})
		release, unblock := context.WithCancel(test.Context())
		defer unblock()
		processed := make(chan struct{})
		dependencies := platform.Dependencies{
			Store: lifecycleStore{
				Store:   postgres.New(storetest.New(test)),
				check:   func() error { actions = append(actions, "session"); return nil },
				recover: func() error { actions = append(actions, "recover"); return nil },
			},
			Jobs: lifecycleJobs{
				start: func(ctx context.Context) error {
					actions = append(actions, "jobs")
					close(jobsStarting)
					select {
					case <-release.Done():
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
				stop: success,
			},
		}
		instance := buildLifecycleService(test, dependencies, func() { close(processed) }, unexpected)
		started := make(chan error, 1)
		go func() { started <- instance.Start(test.Context()) }()
		select {
		case <-jobsStarting:
		case err := <-started:
			test.Fatalf("Start ended before starting jobs: %v", err)
		}
		if !slices.Equal(actions, []string{"session", "recover", "jobs"}) {
			test.Fatalf("start order: %v", actions)
		}
		if status := submitBackground(test.Context(), instance); status == http.StatusAccepted {
			test.Error("background work was admitted before jobs finished starting")
		}
		select {
		case err := <-started:
			test.Fatalf("Start returned early: %v", err)
		default:
		}
		unblock()
		if err := <-started; err != nil {
			test.Fatal(err)
		}
		if status := submitBackground(test.Context(), instance); status != http.StatusAccepted {
			test.Fatalf("background work returned %d after Start", status)
		}
		if err := instance.Stop(test.Context()); err != nil {
			test.Fatal(err)
		}
		select {
		case <-processed:
		default:
			test.Fatal("Stop returned before processing accepted work")
		}
	})

	for _, scenario := range []struct {
		name   string
		failAt string
		want   []string
	}{
		{"failed session check", "session", []string{"session"}},
		{"failed recovery", "recovery", []string{"session", "recovery"}},
		{"partial start", "jobs", []string{"session", "recovery", "jobs", "stop jobs"}},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			failure := errors.New(scenario.name)
			var actions []string
			record := func(action string) error {
				actions = append(actions, action)
				if action == scenario.failAt {
					return failure
				}
				return nil
			}
			dependencies := platform.Dependencies{
				Store: lifecycleStore{
					Store:   postgres.New(storetest.New(test)),
					check:   func() error { return record("session") },
					recover: func() error { return record("recovery") },
				},
				Jobs: lifecycleJobs{
					start: func(context.Context) error { return record("jobs") },
					stop:  func() error { return record("stop jobs") },
				},
			}
			instance := buildLifecycleService(test, dependencies, unexpected, unexpected)
			if err := instance.Start(test.Context()); !errors.Is(err, failure) {
				test.Fatalf("Start returned %v, want %v", err, failure)
			}
			if !slices.Equal(actions, scenario.want) {
				test.Fatalf("start and cleanup order: %v, want %v", actions, scenario.want)
			}
			if status := submitBackground(test.Context(), instance); status == http.StatusAccepted {
				test.Fatal("a failed Start left background work open")
			}
			if err := instance.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
			if !slices.Equal(actions, scenario.want) {
				test.Fatalf("Stop repeated failed-start cleanup: %v", actions)
			}
		})
	}

	test.Run("stop deadline and repeated stop", func(test *testing.T) {
		release, unblock := context.WithCancel(test.Context())
		defer unblock()
		processing := make(chan struct{})
		pool := storetest.New(test)
		dependencies := platform.Dependencies{
			Store: postgres.New(pool),
			Jobs:  postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
		}
		instance := buildLifecycleService(test, dependencies, func() {
			close(processing)
			<-release.Done()
		}, unexpected)
		if err := instance.Start(test.Context()); err != nil {
			test.Fatal(err)
		}
		if status := submitBackground(test.Context(), instance); status != http.StatusAccepted {
			test.Fatalf("background work returned %d", status)
		}
		<-processing
		expired, cancel := context.WithDeadline(test.Context(), time.Time{})
		defer cancel()
		if err := instance.Stop(expired); !errors.Is(err, context.DeadlineExceeded) {
			test.Fatalf("Stop returned %v, want deadline exceeded", err)
		}
		unblock()
		if err := instance.Stop(test.Context()); err != nil {
			test.Fatal(err)
		}
		if err := instance.Stop(expired); err != nil {
			test.Fatalf("Stop of a drained service returned %v", err)
		}
	})

	test.Run("concurrent stops share the drain", func(test *testing.T) {
		release, unblock := context.WithCancel(test.Context())
		defer unblock()
		var stops atomic.Int32
		api := isolated.NewAPI()
		if err := api.SetProviderAndWait(test.Context(), memprovider.NewInMemoryProvider(nil)); err != nil {
			test.Fatal(err)
		}
		test.Cleanup(func() {
			if err := api.Shutdown(context.WithoutCancel(test.Context())); err != nil {
				test.Error(err)
			}
		})
		pool := storetest.New(test)
		jobs := postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
		files, err := blobfiles.Open(test.Context(), map[string]blobfiles.Config{"results": {URL: "mem://", Scope: "tenant"}})
		if err != nil {
			test.Fatal(err)
		}
		test.Cleanup(func() {
			if closeError := files.Close(); closeError != nil {
				test.Error(closeError)
			}
		})
		instance, err := service.NewService(platform.Dependencies{
			Deployment: platform.Deployment{Region: "eu-central", Intervals: map[string]time.Duration{
				"review.sweep": time.Hour, "review.poll": time.Hour,
				"callback.sweep": time.Hour,
				"event.sweep":    time.Hour,
			}},
			Clock: fake.NewControlledClock(), Logger: &fake.Logger{}, Store: postgres.New(pool), Flags: lifecycleFlagClient{api.NewClient()},
			Tenants:    postgres.NewTenants(pool, platform.Deployment{Region: "eu-central"}),
			Schedules:  postgres.NewScheduleStore(pool),
			Partners:   fake.Partners{},
			Files:      files,
			Operations: postgres.Operations{},
			Flows:      postgres.Flows{},
			Deliveries: postgres.New(pool),
			Queue:      &fake.Queue{Topics: map[string]bool{"promotion.events": true, "pilot.promotion-history": true, "zone-rebalance.completed": true}},
			Jobs: lifecycleJobs{
				TrackedJobs:      jobs,
				start:            jobs.Start,
				attemptCleanup:   jobs.RegisterPushAttemptCleanup,
				signatureCleanup: jobs.RegisterPartnerSignatureCleanup,
				retainDiscarded:  jobs.RetainDiscarded,
				stop: func() error {
					stops.Add(1)
					<-release.Done()
					return jobs.Stop(context.WithoutCancel(test.Context()))
				},
			}})
		if err != nil {
			test.Fatal(err)
		}
		if err := instance.Start(test.Context()); err != nil {
			test.Fatal(err)
		}
		results := make(chan error, 2)
		waiting := make(chan struct{}, 2)
		for range 2 {
			go func() { results <- instance.Stop(observeDone{test.Context(), waiting}) }()
		}
		<-waiting
		<-waiting
		select {
		case err := <-results:
			test.Fatalf("Stop returned before the drain finished: %v", err)
		default:
		}
		unblock()
		for range 2 {
			if err := <-results; err != nil {
				test.Fatal(err)
			}
		}
		if count := stops.Load(); count != 1 {
			test.Fatalf("jobs stopped %d times", count)
		}
	})
}

type lifecycleFlagClient struct{ openfeature.IClient }

func (lifecycleFlagClient) Revision(context.Context) (string, error) { return "1", nil }

type observeDone struct {
	context.Context
	waiting chan<- struct{}
}

func (ctx observeDone) Done() <-chan struct{} {
	ctx.waiting <- struct{}{}
	return ctx.Context.Done()
}
