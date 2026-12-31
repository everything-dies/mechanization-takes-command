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

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/cloudevents"
	"github.com/everything-dies/mechanization-takes-command/platform/jwtauth"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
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
	var poolRef atomic.Pointer[pgxpool.Pool]
	health := healthHandler(ctx, &routes, func(ctx context.Context) error {
		if pool := poolRef.Load(); pool != nil {
			return pool.Ping(ctx)
		}
		return nil
	})
	mux.Handle("GET /livez", health)
	mux.Handle("GET /readyz", health)
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		if handler := routes.Load(); handler != nil {
			(*handler).ServeHTTP(writer, request)
			return
		}
		writer.WriteHeader(http.StatusServiceUnavailable)
	})

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", settings.ListenAddress)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 1 << 20}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	if _, port, _ := net.SplitHostPort(settings.ListenAddress); port == "0" {
		fmt.Printf("listening %s\n", listener.Addr())
	}

	var service factory.Service
	var receiving chan error
	pull, stopPull := context.WithCancel(ctx)
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	closeResources := []func(context.Context) error{meterProvider.Shutdown}
	var opsServer *http.Server
	var opsServed chan error
	defer func() {
		stopPull()
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			err = nil
		}
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), settings.Shutdown)
		defer cancel()
		drain(shutdown, settings.DrainDelay)
		routes.Store(nil)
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
		if opsServer != nil {
			if shutdownErr := opsServer.Shutdown(shutdown); shutdownErr != nil {
				err = errors.Join(err, shutdownErr, opsServer.Close())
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

	if settings.OpsAddress != "" {
		opsListener, listenErr := (&net.ListenConfig{}).Listen(ctx, "tcp", settings.OpsAddress)
		if listenErr != nil {
			return listenErr
		}
		opsMux := http.NewServeMux()
		opsMux.Handle("GET /livez", health)
		opsMux.Handle("GET /readyz", health)
		opsMux.Handle("GET /metrics", metricsHandler(reader))
		opsServer = &http.Server{Handler: opsMux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 1 << 20}
		opsServed = make(chan error, 1)
		go func() { opsServed <- opsServer.Serve(opsListener) }()
		if _, port, _ := net.SplitHostPort(settings.OpsAddress); port == "0" {
			fmt.Printf("ops listening %s\n", opsListener.Addr())
		}
	}
	deps := platform.Dependencies{
		Deployment: settings.Deployment, Config: settings.Features, Credentials: settings.Credentials,
		Meter: meterProvider.Meter(settings.Name), Tracer: otel.GetTracerProvider().Tracer(settings.Name),
		Partners: settings.Partners, Clock: platform.WallClock{}, Logger: platform.SlogLogger{Logger: slog.Default()},
	}
	if settings.RegisterMetrics != nil {
		cleanup, regErr := settings.RegisterMetrics(deps.Meter)
		if regErr != nil {
			return regErr
		}
		if cleanup != nil {
			closeResources = append(closeResources, cleanup)
		}
	}
	services, err := configure(deps)
	if err != nil {
		return err
	}
	poolConfig, err := pgxpool.ParseConfig(settings.DatabaseURL)
	if err != nil {
		return errors.New("SC_DATABASE_URL is invalid")
	}
	if settings.DBMaxConns > 0 {
		poolConfig.MaxConns = settings.DBMaxConns
	}
	if settings.DBMinConns > 0 {
		poolConfig.MinConns = settings.DBMinConns
	}
	if settings.DBMaxConnLifetime > 0 {
		poolConfig.MaxConnLifetime = settings.DBMaxConnLifetime
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return err
	}
	poolRef.Store(pool)
	if settings.OnPool != nil {
		settings.OnPool(pool)
	}
	if poolReg, regErr := registerPoolMetrics(deps.Meter, pgxPoolSnapshot(pool)); regErr != nil {
		pool.Close()
		return regErr
	} else if poolReg != nil {
		closeResources = append(closeResources, func(context.Context) error { return poolReg.Unregister() })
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
	deps.Agents = settings.Agents
	if deps.Agents == nil {
		deps.Agents = postgres.NewAgents(pool)
	}
	if deps.AccessAuditor == nil {
		deps.AccessAuditor = postgres.NewAccessAuditor(pool)
	}
	deps.Operations = postgres.Operations{}
	deps.Flows = postgres.Flows{}

	tokens, err := jwtauth.New(ctx, settings.JWT.Endpoint, settings.JWT.Issuer, settings.JWT.Audience)
	if err != nil {
		return err
	}
	if len(settings.AgentJWTIssuers) > 0 {
		tokens.SetAgentIssuers(settings.AgentJWTIssuers)
	}
	deps.Tokens = tokens
	if push := settings.PushJWT; push.Endpoint != "" {
		protocol, protocolError := cloudevents.New(ctx, push.Endpoint, push.Issuer, push.Audience, settings.PushOrigins)
		if protocolError != nil {
			return protocolError
		}
		deps.PushProtocols = map[string]platform.PushProtocol{"cloudevents": protocol}
	}
	if len(settings.Buckets) > 0 {
		if settings.OpenFiles == nil {
			return errors.New("SC_BUCKETS requires Settings.OpenFiles (e.g. github.com/everything-dies/mtc-blob)")
		}
		files, closeFiles, bucketError := settings.OpenFiles(ctx, settings.Buckets)
		if bucketError != nil {
			return bucketError
		}
		deps.Files = files
		if closeFiles != nil {
			closeResources = append(closeResources, closeFiles)
		}
	}
	var queue QueueRunner
	if settings.PubSubProject != "" {
		if settings.OpenQueue == nil {
			return errors.New("SC_PUBSUB_PROJECT requires Settings.OpenQueue (e.g. github.com/everything-dies/mtc-pubsub)")
		}
		queue, err = settings.OpenQueue(ctx, settings.PubSubProject, settings.DeadLetter)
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
		sink, closeSink, sinkError := openTopic(ctx, settings, policy)
		if sinkError != nil {
			return fmt.Errorf("open outbox sink %q: %w", name, sinkError)
		}
		destinations[name] = sink
		if closeSink != nil {
			closeResources = append(closeResources, closeSink)
		}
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
	handler := wrapServiceHandler(service.HTTP, settings.WrapHandler)
	routes.Store(&handler)
	select {
	case <-ctx.Done():
		return nil
	case err := <-receiving:
		receiving = nil
		return err
	case err := <-served:
		return err
	case err := <-opsServed:
		return err
	}
}

type sinks map[string]platform.Sink

func (sinks sinks) Lookup(name string) (platform.Sink, bool) {
	sink, ok := sinks[name]
	return sink, ok
}

func openTopic(ctx context.Context, settings Settings, policy factory.SinkPolicy) (platform.Sink, func(context.Context) error, error) {
	topic := settings.Topics[policy.Handle]
	if topic == "" {
		topic = policy.Handle
	}
	if settings.OpenTopicSink == nil {
		return nil, nil, errors.New("outbox sink requires Settings.OpenTopicSink (e.g. github.com/everything-dies/mtc-pubsub or github.com/everything-dies/mtc-kafka)")
	}
	return settings.OpenTopicSink(ctx, settings, policy, topic)
}

func wrapServiceHandler(handler http.Handler, wrap func(http.Handler) http.Handler) http.Handler {
	if wrap != nil {
		return wrap(handler)
	}
	return handler
}
