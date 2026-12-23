package pubsubqueue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	forecastTopic = "parking.forecasts"
	forecastPath  = "projects/parking/topics/" + forecastTopic
	deadPath      = "projects/parking/topics/dead"
)

type forecast struct {
	Zone   string `json:"zone"`
	Tenant string `json:"tenant"`
}

func TestMain(tests *testing.M) { storetest.Run(tests) }

func TestRunDeliversToHandleAndStops(test *testing.T) {
	server := pstest.NewServer()
	queue := openQueue(test, server)
	createForecastSubscription(test, queue)
	handled := make(chan forecast, 1)
	service := startService(test, platform.Dependencies{Queue: queue, Store: testStore{}, Logger: &fake.Logger{}}, factory.Subscriber[forecast]{
		Name: "zone-search-time", Topic: forecastTopic,
		Identify: func(event forecast) string { return event.Zone },
		Handle: func(ctx context.Context, env factory.Env, event forecast) error {
			if env.Caller.Tenant != "lisbon" || platform.TraceID(ctx) != "parking-trace" {
				test.Errorf("Handle tenant = %q, trace = %q", env.Caller.Tenant, platform.TraceID(ctx))
			}
			handled <- event
			return nil
		},
	})
	id := publishForecast(test, queue, server)
	ctx, stop := startRun(test, queue, service.Subscriptions)
	if event := receiveEvent(test, ctx, handled); event.Zone != "centre" || event.Tenant != "berlin" {
		test.Fatalf("Handle event = %+v", event)
	}
	waitForAck(test, ctx, server, id)
	stop()
}

func TestRunRedeliversToDeadLetter(test *testing.T) {
	server := pstest.NewServer()
	queue := openQueue(test, server)
	createForecastSubscription(test, queue)
	createTopic(test, queue, deadPath)
	pool := storetest.New(test)
	var handled atomic.Int32
	service := startService(test, platform.Dependencies{
		Queue: queue, Store: postgres.New(pool), Logger: &fake.Logger{},
		Jobs: postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
	}, factory.Subscriber[forecast]{
		Name: "zone-search-time", Topic: forecastTopic, Attempts: 3, Concurrency: 1,
		Identify: func(event forecast) string { return event.Zone },
		Handle: func(context.Context, factory.Env, forecast) error {
			handled.Add(1)
			return errors.New("private forecast failure")
		},
	})
	id := publishForecast(test, queue, server)
	ctx, stop := startRun(test, queue, service.Subscriptions)
	waitForAck(test, ctx, server, id)
	stop()

	var failures int
	readContext := test.Context()
	if err := pgx.BeginFunc(readContext, pool, func(tx pgx.Tx) error {
		const city = "lisbon"
		if _, err := tx.Exec(readContext, "SELECT set_config('app.tenant', $1, true)", city); err != nil {
			return err
		}
		return tx.QueryRow(readContext, "SELECT failures FROM public.push_attempts WHERE tenant = $1 AND topic = $2 AND message_id = $3",
			city, forecastTopic, id).Scan(&failures)
	}); err != nil {
		test.Fatal(err)
	}
	if message := server.Message(id); message.Deliveries != 3 || handled.Load() != 3 || failures != 3 {
		test.Fatalf("deliveries = %d, Handle calls = %d, stored failures = %d, want 3 each", message.Deliveries, handled.Load(), failures)
	}
	messages := server.Messages()
	if len(messages) != 2 {
		test.Fatalf("published %d messages, want the original and one dead letter", len(messages))
	}
	for _, message := range messages {
		if message.ID == id {
			continue
		}
		attrs := message.Attributes
		if message.Topic != deadPath || string(message.Data) != string(server.Message(id).Data) ||
			attrs["reason"] != "500: internal error" || attrs["message-id"] != id || attrs["tenant"] != "lisbon" || attrs["trace-id"] != "parking-trace" {
			test.Fatalf("dead letter = %+v", message)
		}
	}
}

func TestRunRedeliversAfterDeadLetterPublishFails(test *testing.T) {
	var publishes atomic.Int32
	server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: reactor(func(request any) (bool, any, error) {
		if request.(*pubsubpb.PublishRequest).Topic != deadPath {
			return false, nil, nil
		}
		publishes.Add(1)
		return true, &pubsubpb.PublishResponse{}, status.Error(codes.Unavailable, "dead-letter publish unavailable")
	})})
	queue := openQueue(test, server)
	createForecastSubscription(test, queue)
	createTopic(test, queue, deadPath)
	id := publishForecast(test, queue, server)
	delivered := make(chan platform.Message, 2)
	runtime := factory.New(platform.Dependencies{Queue: queue, Store: testStore{}, Logger: &fake.Logger{}})
	handle := runtime.Handler(factory.Consumer{Topic: forecastTopic,
		Poison: func(error) bool { return true },
		Handle: func(context.Context, platform.Tx, platform.Message) error { return errors.New("forecast rejected") },
	})
	subscription := platform.Subscription{Topic: forecastTopic, Concurrency: 1, Handler: func(ctx context.Context, message platform.Message) error {
		delivered <- message
		if publishes.Load() > 0 {
			<-ctx.Done()
			return ctx.Err()
		}
		return handle(ctx, message)
	}}
	ctx, stop := startRun(test, queue, map[string]platform.Subscription{forecastTopic: subscription})
	for range 2 {
		message := receiveEvent(test, ctx, delivered)
		if message.ID != id || message.Topic != forecastTopic || message.Attempt != 0 {
			test.Fatalf("delivery = %+v, want the original message with no server attempt", message)
		}
	}
	stop()
	if attempts := publishes.Load(); attempts != 1 || server.Message(id).Acks != 0 {
		test.Fatalf("dead-letter publish RPCs = %d, original acks = %d, want 1 and 0", attempts, server.Message(id).Acks)
	}
}

func TestRunConcurrencyOne(test *testing.T) {
	limits := make(chan int64, 8)
	queueServer := pstest.NewServer()
	queue := openQueue(test, queueServer, option.WithGRPCDialOption(grpc.WithStreamInterceptor(
		func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, stream grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			clientStream, err := stream(ctx, desc, conn, method, opts...)
			if err != nil {
				return nil, err
			}
			return &limitStream{ClientStream: clientStream, limits: limits}, nil
		},
	)))
	createForecastSubscription(test, queue)
	first, second := publishForecast(test, queue, queueServer), publishForecast(test, queue, queueServer)
	entered := make(chan string, 2)
	release := make(chan struct{})
	var active atomic.Int32
	subscription := platform.Subscription{Topic: forecastTopic, Concurrency: 1, Handler: func(ctx context.Context, message platform.Message) error {
		if count := active.Add(1); count != 1 {
			test.Errorf("simultaneous deliveries = %d", count)
		}
		defer active.Add(-1)
		entered <- message.ID
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}}
	ctx, stop := startRun(test, queue, map[string]platform.Subscription{forecastTopic: subscription})
	if limit := receiveEvent(test, ctx, limits); limit != 1 {
		test.Fatalf("StreamingPull outstanding limit = %d, want 1", limit)
	}
	firstDelivery := receiveEvent(test, ctx, entered)
	close(release)
	secondDelivery := receiveEvent(test, ctx, entered)
	if firstDelivery == secondDelivery || (firstDelivery != first && firstDelivery != second) || (secondDelivery != first && secondDelivery != second) {
		test.Fatalf("received %q and %q, want %q and %q", firstDelivery, secondDelivery, first, second)
	}
	waitForAck(test, ctx, queueServer, first)
	waitForAck(test, ctx, queueServer, second)
	stop()
}

type limitStream struct {
	grpc.ClientStream
	limits chan<- int64
}

func (stream *limitStream) SendMsg(message any) error {
	if request, ok := message.(*pubsubpb.StreamingPullRequest); ok && request.GetSubscription() != "" {
		stream.limits <- request.GetMaxOutstandingMessages()
	}
	return stream.ClientStream.SendMsg(message)
}

type testStore struct{ platform.Store }

func (testStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(testTx{})
}

type testTx struct{ platform.Tx }

func (testTx) Lock(string, string) error              { return nil }
func (testTx) Get(string, string, any) (int64, error) { return 0, platform.ErrNotFound }
func (testTx) Put(string, string, any, int64) (int64, error) {
	return 1, nil
}

func startService(test *testing.T, deps platform.Dependencies, subscriber factory.Subscriber[forecast]) factory.Service {
	test.Helper()
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.Subscribe(runtime, service, subscriber)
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

func startRun(test *testing.T, queue *Queue, subscriptions map[string]platform.Subscription) (context.Context, func()) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	done := make(chan error, 1)
	go func() { done <- queue.Run(ctx, subscriptions) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				test.Error(err)
			}
		case <-time.After(7 * time.Second):
			test.Error("Run did not stop after cancellation")
		}
	})
	test.Cleanup(stop)
	return ctx, stop
}

func createTopic(test *testing.T, queue *Queue, path string) {
	test.Helper()
	if _, err := queue.client.TopicAdminClient.CreateTopic(test.Context(), &pubsubpb.Topic{Name: path}); err != nil {
		test.Fatal(err)
	}
}

func createForecastSubscription(test *testing.T, queue *Queue) {
	test.Helper()
	createTopic(test, queue, forecastPath)
	_, err := queue.client.SubscriptionAdminClient.CreateSubscription(test.Context(), &pubsubpb.Subscription{
		Name: "projects/parking/subscriptions/" + forecastTopic, Topic: forecastPath,
	})
	if err != nil {
		test.Fatal(err)
	}
}

func publishForecast(test *testing.T, queue *Queue, server *pstest.Server) string {
	test.Helper()
	message := platform.Message{Body: []byte(`{"zone":"centre","tenant":"berlin"}`), Tenant: "lisbon", TraceID: "parking-trace"}
	if err := queue.Publish(test.Context(), forecastTopic, message); err != nil {
		test.Fatal(err)
	}
	messages := server.Messages()
	return messages[len(messages)-1].ID
}

func receiveEvent[T any](test *testing.T, ctx context.Context, events <-chan T) T {
	test.Helper()
	select {
	case event := <-events:
		return event
	case <-ctx.Done():
		test.Fatal("timed out waiting for a delivery event")
		var event T
		return event
	}
}

func waitForAck(test *testing.T, ctx context.Context, server *pstest.Server, id string) {
	test.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for server.Message(id).Acks == 0 {
		select {
		case <-ctx.Done():
			test.Fatalf("timed out waiting for acknowledgment of %q", id)
		case <-tick.C:
		}
	}
}
