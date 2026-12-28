package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/outbox"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/blobfiles"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/cloudevents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/jwtauth"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/pubsubqueue"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// HTTPServices resolves declared HTTP sinks from the application's handles.
type HTTPServices interface {
	HTTPSink(string) (platform.Sink, bool)
}

// Main loads the settings and runs a service until SIGTERM or SIGINT.
func Main[S HTTPServices](build func(platform.Dependencies, S) (factory.Service, error), policies func() map[string]factory.SinkPolicy, configure func(platform.Dependencies) (S, error), options ...postgres.Option) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	settings, err := FromEnv()
	if err == nil {
		err = Run(ctx, settings, build, policies(), configure, options...)
	}
	stop()
	if err != nil {
		slog.Error("host stopped", "error", err)
		os.Exit(1)
	}
}

// Run serves the configured application until ctx is canceled or a component fails.
func Run[S HTTPServices](ctx context.Context, settings Settings, build func(platform.Dependencies, S) (factory.Service, error), policies map[string]factory.SinkPolicy, configure func(platform.Dependencies) (S, error), options ...postgres.Option) (err error) {
	ctx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	var routes atomic.Pointer[http.Handler]
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(writer http.ResponseWriter, _ *http.Request) {
		if routes.Load() == nil || ctx.Err() != nil {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		if handler := routes.Load(); handler != nil && ctx.Err() == nil {
			(*handler).ServeHTTP(writer, request)
			return
		}
		writer.WriteHeader(http.StatusServiceUnavailable)
	})

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", settings.ListenAddress)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	if _, port, _ := net.SplitHostPort(settings.ListenAddress); port == "0" {
		fmt.Printf("listening %s\n", listener.Addr())
	}

	var service factory.Service
	var receiving chan error
	pull, stopPull := context.WithCancel(ctx)
	var closeResources []func(context.Context) error
	defer func() {
		routes.Store(nil)
		stopPull()
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			err = nil
		}
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), settings.Shutdown)
		defer cancel()
		if service.Stop != nil {
			err = errors.Join(err, service.Stop(shutdown))
		}
		if receiving != nil {
			select {
			case receiveErr := <-receiving:
				err = errors.Join(err, receiveErr)
			case <-shutdown.Done():
				err = errors.Join(err, shutdown.Err())
			}
		}
		if shutdownErr := server.Shutdown(shutdown); shutdownErr != nil {
			err = errors.Join(err, shutdownErr, server.Close())
		}
		closed := make(chan error, 1)
		go func() {
			var closeError error
			for i := len(closeResources) - 1; i >= 0; i-- {
				closeError = errors.Join(closeError, closeResources[i](shutdown))
			}
			closed <- closeError
		}()
		select {
		case closeError := <-closed:
			err = errors.Join(err, closeError)
		case <-shutdown.Done():
			err = errors.Join(err, shutdown.Err())
		}
	}()

	deps := platform.Dependencies{
		Deployment: settings.Deployment, Config: settings.Features, Credentials: settings.Credentials,
		Partners: settings.Partners, Clock: platform.WallClock{}, Logger: platform.SlogLogger{Logger: slog.Default()},
	}
	services, err := configure(deps)
	if err != nil {
		return err
	}
	poolConfig, err := pgxpool.ParseConfig(settings.DatabaseURL)
	if err != nil {
		return errors.New("SC_DATABASE_URL is invalid")
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return err
	}
	closeResources = append(closeResources, func(context.Context) error {
		pool.Close()
		return nil
	})
	store := postgres.New(pool, options...)
	deps.Store, deps.Deliveries = store, store
	deps.Jobs = postgres.NewWorkerJobs(pool, river.Config{ID: settings.Name, JobTimeout: settings.JobTimeout})
	deps.Schedules = postgres.NewScheduleStore(pool)
	deps.Tenants = postgres.NewTenants(pool, settings.Deployment)
	deps.Operations = postgres.Operations{}
	deps.Flows = postgres.Flows{}

	deps.Tokens, err = jwtauth.New(ctx, settings.JWT.Endpoint, settings.JWT.Issuer, settings.JWT.Audience)
	if err != nil {
		return err
	}
	if push := settings.PushJWT; push.Endpoint != "" {
		protocol, protocolError := cloudevents.New(ctx, push.Endpoint, push.Issuer, push.Audience, settings.PushOrigins)
		if protocolError != nil {
			return protocolError
		}
		deps.PushProtocols = map[string]platform.PushProtocol{"cloudevents": protocol}
	}
	if len(settings.Buckets) > 0 {
		files, bucketError := blobfiles.Open(ctx, settings.Buckets)
		if bucketError != nil {
			return bucketError
		}
		deps.Files = files
		closeResources = append(closeResources, func(context.Context) error { return files.Close() })
	}
	var queue *pubsubqueue.Queue
	if settings.PubSubProject != "" {
		queue, err = pubsubqueue.New(ctx, settings.PubSubProject, settings.DeadLetter)
		if err != nil {
			return err
		}
		deps.Queue = queue
		closeResources = append(closeResources, queue.Close)
	}
	destinations := make(sinks, len(policies))
	for name, policy := range policies {
		if policy.Type == "http" {
			sink, ok := services.HTTPSink(policy.Handle)
			if !ok {
				return fmt.Errorf("outbox sink %q requires HTTP service %q", name, policy.Handle)
			}
			destinations[name] = sink
			continue
		}
		sink, sinkError := openTopic(ctx, settings, policy)
		if sinkError != nil {
			return fmt.Errorf("open outbox sink %q: %w", name, sinkError)
		}
		destinations[name] = sink
		closeResources = append(closeResources, sink.Close)
	}
	deps.Sinks = destinations
	service, err = build(deps, services)
	if err != nil {
		return err
	}
	if err := service.Start(ctx); err != nil {
		return err
	}
	if len(service.Subscriptions) > 0 {
		if queue == nil {
			return errors.New("pull subscriptions require SC_PUBSUB_PROJECT")
		}
		receiving = make(chan error, 1)
		go func(result chan<- error) { result <- queue.Run(pull, service.Subscriptions) }(receiving)
	}
	routes.Store(&service.HTTP)
	select {
	case <-ctx.Done():
		return nil
	case err := <-receiving:
		receiving = nil
		return err
	case err := <-served:
		return err
	}
}

type sinks map[string]platform.Sink

func (sinks sinks) Lookup(name string) (platform.Sink, bool) {
	sink, ok := sinks[name]
	return sink, ok
}

func openTopic(ctx context.Context, settings Settings, policy factory.SinkPolicy) (*outbox.TopicSink, error) {
	topic := settings.Topics[policy.Handle]
	if topic == "" {
		topic = policy.Handle
	}
	switch policy.Type {
	case "push":
		if settings.PubSubProject == "" {
			return nil, errors.New("SC_PUBSUB_PROJECT is required")
		}
		return outbox.OpenPush(ctx, settings.PubSubProject, topic, policy.Timeout, policy.Failures, policy.Cooldown)
	case "broker":
		if len(settings.KafkaBrokers) == 0 {
			return nil, errors.New("SC_KAFKA_BROKERS is required")
		}
		return outbox.OpenBroker(settings.KafkaBrokers, nil, topic, policy.Timeout, policy.Failures, policy.Cooldown)
	default:
		return nil, fmt.Errorf("unknown sink type %q", policy.Type)
	}
}
