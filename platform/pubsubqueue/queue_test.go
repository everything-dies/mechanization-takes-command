package pubsubqueue

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"gocloud.dev/pubsub"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type reactor func(any) (bool, any, error)

func (react reactor) React(request any) (bool, any, error) { return react(request) }

func openQueue(test *testing.T, server *pstest.Server, options ...option.ClientOption) *Queue {
	test.Helper()
	test.Cleanup(func() {
		if err := server.Close(); err != nil {
			test.Error(err)
		}
	})
	options = append([]option.ClientOption{
		option.WithEndpoint(server.Addr), option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}, options...)
	queue, err := New(test.Context(), "parking", "dead", options...)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := queue.Close(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return queue
}

func TestExists(test *testing.T) {
	server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "GetSubscription", Reactor: reactor(func(request any) (bool, any, error) {
		if request.(*pubsubpb.GetSubscriptionRequest).Subscription == "projects/parking/subscriptions/denied" {
			return true, &pubsubpb.Subscription{}, status.Error(codes.PermissionDenied, "subscription access denied")
		}
		return false, nil, nil
	})})
	queue := openQueue(test, server)
	_, err := queue.client.TopicAdminClient.CreateTopic(test.Context(), &pubsubpb.Topic{Name: "projects/parking/topics/events"})
	if err != nil {
		test.Fatal(err)
	}
	_, err = queue.client.SubscriptionAdminClient.CreateSubscription(test.Context(), &pubsubpb.Subscription{Name: "projects/parking/subscriptions/existing", Topic: "projects/parking/topics/events"})
	if err != nil {
		test.Fatal(err)
	}
	for _, testCase := range []struct {
		topic string
		want  bool
	}{{"existing", true}, {"missing", false}} {
		got, callErr := queue.Exists(test.Context(), testCase.topic)
		if callErr != nil || got != testCase.want {
			test.Errorf("Exists(%q) = %v, %v; want %v, nil", testCase.topic, got, callErr, testCase.want)
		}
	}
	if exists, err := queue.Exists(test.Context(), "denied"); exists || status.Code(err) != codes.PermissionDenied {
		test.Fatalf("Exists(denied) = %v, %v, want permission denied", exists, err)
	}
}

func TestMissingSubscriptionSkipsConsumer(test *testing.T) {
	queue := openQueue(test, pstest.NewServer())
	logger := &fake.Logger{}
	deps := platform.Dependencies{Queue: queue, Store: testStore{}, Logger: logger, Deployment: platform.Deployment{Region: "pt"}}
	service := startService(test, deps, factory.Subscriber[forecast]{
		Name: "zone-search-time", Topic: forecastTopic, SkipMissingQueue: true,
		Identify: func(event forecast) string { return event.Zone },
		Handle:   func(context.Context, factory.Env, forecast) error { return errors.New("skipped Handle called") },
	})
	if len(service.Subscriptions) != 0 || len(logger.Lines) != 1 {
		test.Fatalf("subscriptions = %v, logs = %v", service.Subscriptions, logger.Lines)
	}
	if line := logger.Lines[0]; line.Fields["reason"] != "queue_missing" || line.Fields["region"] != "pt" {
		test.Fatalf("skip log = %+v", line)
	}
}

func TestMessage(test *testing.T) {
	got := Message(&pubsub.Message{LoggableID: "m-1", Body: []byte(`{"x":1}`), Metadata: map[string]string{"tenant": "lisbon", "trace-id": "trace-1"}})
	if got.ID != "m-1" || string(got.Body) != `{"x":1}` || got.Tenant != "lisbon" || got.TraceID != "trace-1" {
		test.Fatalf("Message = %+v", got)
	}
}
