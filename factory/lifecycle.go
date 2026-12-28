package factory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/flagsgoff"
	"github.com/open-feature/go-sdk/openfeature"
	"go.opentelemetry.io/otel/metric"
)

// SinkPolicy describes a declared outbox transport.
type SinkPolicy struct {
	Type     string
	Handle   string
	Timeout  time.Duration
	Failures int
	Cooldown time.Duration
}

// Service exposes the HTTP handler and pull subscriptions for a host to serve after Start.
type Service struct {
	HTTP http.Handler
	// Subscriptions lists declared consumers at Build and enabled consumers after Start.
	Subscriptions map[string]platform.Subscription
	// OutboxRoutes maps declared events to sink names. Every service includes audit.
	OutboxRoutes map[string][]string
	// FeatureEvents holds the events each feature is allowed to publish.
	FeatureEvents map[string][]string
	// OutboxAttempts holds each sink's attempt limit from the build.
	OutboxAttempts map[string]int
	// OutboxWorkers holds each sink's River worker limit from the build.
	OutboxWorkers map[string]int
	// Start runs the start-up checks and starts background work. The host can serve when it returns nil.
	Start func(context.Context) error
	// Stop closes background admission and waits for accepted work within the context.
	Stop func(context.Context) error

	mux           *http.ServeMux
	workers       []serviceWorkers
	features      []featureMount
	hasFlags      bool
	partnerAuth   bool
	pushIngress   bool
	consumer      bool
	callbackFiles bool
	schedules     []ScheduleTask
	flows         map[string]time.Duration
}

type serviceWorkers interface {
	start()
	close()
	wait()
}

// Mount registers a feature without outside handles.
type Mount func(runtime *Runtime, service *Service) error

// BuildWithServices passes the same configured handles to every feature.
func BuildWithServices[S interface{ Has(string) bool }](deps platform.Dependencies, services S, mounts ...func(*Runtime, *Service, S) error) (Service, error) {
	return Build(deps, func(runtime *Runtime, service *Service) error {
		runtime.hasService = services.Has
		for _, mount := range mounts {
			if err := mount(runtime, service, services); err != nil {
				return err
			}
		}
		return nil
	})
}

// Build validates feature declarations without doing I/O or publishing routes.
func Build(deps platform.Dependencies, mounts ...Mount) (Service, error) {
	runtime := New(deps)
	var published atomic.Pointer[http.ServeMux]
	service := Service{
		HTTP: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if mux := published.Load(); mux != nil {
				mux.ServeHTTP(writer, request)
				return
			}
			http.NotFound(writer, request)
		}),
		mux:            http.NewServeMux(),
		Subscriptions:  map[string]platform.Subscription{},
		OutboxRoutes:   map[string][]string{"audit": nil},
		FeatureEvents:  map[string][]string{},
		OutboxAttempts: map[string]int{},
		OutboxWorkers:  map[string]int{},
	}
	for _, mount := range mounts {
		if err := mount(runtime, &service); err != nil {
			return Service{}, err
		}
	}
	runtime.outboxRoutes = make(map[string][]string, len(service.OutboxRoutes))
	for topic, sinks := range service.OutboxRoutes {
		runtime.outboxRoutes[topic] = slices.Clone(sinks)
	}
	runtime.featureEvents = make(map[string][]string, len(service.FeatureEvents))
	for feature, events := range service.FeatureEvents {
		runtime.featureEvents[feature] = slices.Clone(events)
	}
	runtime.outboxAttempts = maps.Clone(service.OutboxAttempts)
	outboxWorkers := maps.Clone(service.OutboxWorkers)
	service.mux = nil
	var mutex sync.Mutex
	var starting sync.WaitGroup
	var cancelStart context.CancelFunc
	var stopped, jobsAttempted bool
	var stopError error
	var flagClient *flagsgoff.Client
	var tickMetric metric.Registration
	drained := make(chan struct{})
	service.Start = func(ctx context.Context) (err error) {
		mutex.Lock()
		if cancelStart != nil || stopped {
			mutex.Unlock()
			return errors.New("the service has already started or stopped")
		}
		startContext, cancel := context.WithCancel(ctx)
		cancelStart = cancel
		starting.Add(1)
		mutex.Unlock()
		defer func() {
			if err != nil {
				cancel()
			}
			starting.Done()
			if err != nil {
				if cleanupError := service.Stop(context.WithoutCancel(ctx)); cleanupError != nil {
					err = errors.Join(err, cleanupError)
				}
			}
		}()

		if store, ok := deps.Store.(interface{ CheckSessionMode(context.Context) error }); ok {
			if sessionError := store.CheckSessionMode(startContext); sessionError != nil {
				return sessionError
			}
		}
		active, skippedTopics, err := activateFeatures(startContext, deps, service.features)
		if err != nil {
			return err
		}
		if active.callbackFiles && deps.Files == nil {
			return errors.New("flow callback files require Dependencies.Files")
		}
		if active.partnerAuth {
			if deps.Partners == nil {
				return errors.New("partner authentication requires a partner provider")
			}
			if _, ok := deps.Store.(partnerSignatureStore); !ok {
				return errors.New("partner authentication requires a signature replay store")
			}
			if _, ok := deps.Jobs.(interface{ RegisterPartnerSignatureCleanup() error }); !ok {
				return errors.New("partner authentication requires a signature cleanup job adapter")
			}
		}
		tasks := make([]ScheduleTask, 0, len(service.schedules))
		for _, task := range service.schedules {
			if _, mounted := active.flows[task.flow]; task.flow == "" || mounted {
				tasks = append(tasks, task)
			}
		}
		enabledSchedules, err := resolveSchedules(deps, tasks)
		if err != nil {
			return err
		}
		var maxAge time.Duration
		for _, age := range active.flows {
			maxAge = max(maxAge, age)
		}
		if maxAge > 0 {
			jobs, ok := deps.Jobs.(interface{ RetainDiscarded(time.Duration) error })
			if !ok {
				return errors.New("active flows require a discarded job retention adapter")
			}
			// The sweep reads why a dispatch job ended, so River must keep the job longer than the run can wait.
			const day = 24 * time.Hour
			retention := max(7*day, maxAge+day)
			if err = jobs.RetainDiscarded(retention); err != nil {
				return fmt.Errorf("configure flow dispatch job retention: %w", err)
			}
		}
		if len(enabledSchedules) != 0 && deps.Store != nil {
			pending, migrationError := deps.Store.Pending(startContext)
			if migrationError != nil {
				return fmt.Errorf("check migrations before schedules: %w", migrationError)
			}
			if len(pending) != 0 {
				return fmt.Errorf("schedules require applied migrations: %v", pending)
			}
		}
		if reconcileError := runtime.reconcileEnsureIntents(startContext, service.schedules); reconcileError != nil {
			return reconcileError
		}
		for _, task := range enabledSchedules {
			for _, dependency := range task.Requires {
				if runtime.hasService == nil || !runtime.hasService(dependency) {
					return fmt.Errorf("schedule %q requires outside service %q", task.Name, dependency)
				}
			}
			active.hasFlags = active.hasFlags || len(task.Flags) > 0
		}
		if active.hasFlags {
			if runtime.Deps.Flags == nil {
				if deps.Files == nil {
					return errors.New("flags require an OpenFeature client or the flags file bucket")
				}
				flagContext := runtime.metricContext(startContext, featureScope{name: "flags"})
				flagClient, err = flagsgoff.Open(flagContext, measuredFiles{deps.Files}, deps.Intervals["flags"])
				if err != nil {
					return fmt.Errorf("load flag dataset: %w", err)
				}
				runtime.Deps.Flags = flagClient
			}
			if runtime.Deps.Flags.State() != openfeature.ReadyState {
				return errors.New("the feature flag provider is not ready")
			}
			if !hasFlagRevision(runtime.Deps.Flags) {
				return errors.New("the feature flag provider must expose dataset revisions")
			}
		}
		if schedules, ok := deps.Schedules.(interface {
			RegisterTickMetric(metric.Meter, string) (metric.Registration, error)
		}); ok && deps.Meter != nil && deps.Region != "" {
			tickMetric, err = schedules.RegisterTickMetric(deps.Meter, deps.Region)
			if err != nil {
				return fmt.Errorf("register schedule tick metric: %w", err)
			}
		}
		if err := runtime.Recover(startContext); err != nil {
			return err
		}
		if err := runStartupTasks(startContext, deps, runtime, enabledSchedules); err != nil {
			return err
		}
		if err := startContext.Err(); err != nil {
			return err
		}
		if active.partnerAuth {
			jobs, ok := deps.Jobs.(interface{ RegisterPartnerSignatureCleanup() error })
			if !ok {
				return errors.New("partner authentication requires a signature cleanup job adapter")
			}
			if err := jobs.RegisterPartnerSignatureCleanup(); err != nil {
				return err
			}
		}
		if _, countsAttempts := deps.Store.(pushAttemptStore); active.consumer && countsAttempts {
			jobs, ok := deps.Jobs.(interface{ RegisterPushAttemptCleanup() error })
			if !ok {
				if active.pushIngress {
					return errors.New("push ingress requires an attempt cleanup job adapter")
				}
				return errors.New("pull consumers with an attempt store require an attempt cleanup job adapter")
			}
			if err := jobs.RegisterPushAttemptCleanup(); err != nil {
				return err
			}
		}
		if deps.Jobs != nil {
			if err := runtime.registerRelays(outboxWorkers); err != nil {
				return err
			}
			jobsAttempted = true
			if err := deps.Jobs.Start(startContext); err != nil {
				return err
			}
		}
		mutex.Lock()
		defer mutex.Unlock()
		if stopped {
			return errors.New("the service has stopped")
		}
		if err := startContext.Err(); err != nil {
			return err
		}
		service.workers = append(service.workers, active.workers...)
		for _, task := range enabledSchedules {
			if task.Trigger != "startup" {
				service.workers = append(service.workers, newScheduleWorker(runtime, task))
			}
		}
		for _, workers := range service.workers {
			workers.start()
		}
		for _, topic := range skippedTopics {
			delete(service.Subscriptions, topic)
		}
		published.Store(active.mux)
		return nil
	}
	service.Stop = func(ctx context.Context) error {
		mutex.Lock()
		if !stopped {
			stopped = true
			if cancelStart != nil {
				cancelStart()
			}
			for _, workers := range service.workers {
				workers.close()
			}
			go func() {
				starting.Wait()
				if tickMetric != nil {
					stopError = tickMetric.Unregister()
				}
				if jobsAttempted {
					stopError = errors.Join(stopError, deps.Jobs.Stop(context.WithoutCancel(ctx)))
				}
				for _, workers := range service.workers {
					workers.wait()
				}
				if flagClient != nil {
					stopError = errors.Join(stopError, flagClient.Close(context.WithoutCancel(ctx)))
				}
				close(drained)
			}()
		}
		mutex.Unlock()
		select {
		case <-drained:
			return stopError
		default:
		}
		select {
		case <-drained:
			return stopError
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return service, nil
}
