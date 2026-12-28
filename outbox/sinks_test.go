package outbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"golang.org/x/oauth2"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestSinkIdentityAndAcknowledgment(test *testing.T) {
	event := platform.Outbound{ID: "tariff-42", Topic: "tariff.approved", TraceID: "trace-9", Body: []byte(`{"tariff":"t1"}`)}
	test.Run("http", func(test *testing.T) { checkHTTPAcknowledgment(test, event) })
	test.Run("push", func(test *testing.T) { checkPushAcknowledgment(test, event) })
	test.Run("broker", func(test *testing.T) { checkBrokerAcknowledgment(test, event) })
}

func checkHTTPAcknowledgment(test *testing.T, event platform.Outbound) {
	test.Helper()
	delivery := platform.Delivery{Sink: "tariff-audit"}
	var attempts, accepted atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		attempt := attempts.Add(1)
		body, err := io.ReadAll(request.Body)
		if err != nil || string(body) != string(event.Body) || request.Method != http.MethodPost || request.URL.Path != "/events" ||
			request.Header.Get("Authorization") != "Bearer audit-token" ||
			request.Header.Get("Idempotency-Key") != "tariff-42:tariff-audit" || request.Header.Get(platform.TraceHeader) != event.TraceID {
			test.Errorf("unexpected audit request: %s %s, headers %v, body %s, error %v", request.Method, request.URL.Path, request.Header, body, err)
		}
		switch attempt {
		case 1:
			writer.WriteHeader(http.StatusUnauthorized)
		case 2:
			writer.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			accepted.Add(1)
			connection, _, err := http.NewResponseController(writer).Hijack()
			if err != nil {
				test.Error(err)
				return
			}
			if err := connection.Close(); err != nil {
				test.Error(err)
			}
		case 4:
			accepted.Add(1)
			writer.WriteHeader(http.StatusNoContent)
		default:
			http.Redirect(writer, request, "/second-attempt", http.StatusFound)
		}
	}))
	test.Cleanup(server.Close)

	var sink platform.Sink
	_, err := app.Build(platform.Dependencies{
		Deployment:  platform.Deployment{Services: map[string]string{"parking-audit": server.URL}},
		Credentials: platform.FixedCredentials(&oauth2.Token{AccessToken: "audit-token"}),
	}, func(_ *factory.Runtime, _ *factory.Service, services app.Services) error {
		var ok bool
		sink, ok = services.HTTPSink("parking-audit")
		if !ok {
			return errors.New("parking-audit service has no HTTP sink")
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	checkAcknowledgmentSequence(test, sink, event, delivery, attempts.Load, accepted.Load)
	if err := sink.Send(test.Context(), event, delivery); !errors.Is(err, platform.ErrRejected) || attempts.Load() != 5 {
		test.Errorf("redirect = %v after %d requests, want a refusal after five requests", err, attempts.Load())
	}
}

func checkPushAcknowledgment(test *testing.T, event platform.Outbound) {
	test.Helper()
	const topic = "tariff-changes"
	delivery := platform.Delivery{Sink: topic}
	var attempts atomic.Int64
	server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: publishReactor(func(request *pubsubpb.PublishRequest) (bool, any, error) {
		attempt := attempts.Add(1)
		expected := map[string]string{messageIDKey: "tariff-42:tariff-changes", "event-id": event.ID, "sink": delivery.Sink, "trace-id": event.TraceID, "event": event.Topic, "region": "", "tenant": ""}
		if len(request.Messages) != 1 || string(request.Messages[0].Data) != string(event.Body) || !maps.Equal(request.Messages[0].Attributes, expected) {
			test.Errorf("unexpected push request: %v", request)
		}
		switch attempt {
		case 1:
			return true, &pubsubpb.PublishResponse{}, status.Error(codes.PermissionDenied, "publish refused")
		case 2:
			return true, &pubsubpb.PublishResponse{}, status.Error(codes.Unavailable, "publisher down")
		default:
			return false, nil, nil
		}
	})})
	test.Cleanup(func() {
		if err := server.Close(); err != nil {
			test.Error(err)
		}
	})
	if _, err := server.GServer.CreateTopic(test.Context(), &pubsubpb.Topic{Name: "projects/parking/topics/" + topic}); err != nil {
		test.Fatal(err)
	}
	dropAck := func(ctx context.Context, method string, request, response any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		err := invoke(ctx, method, request, response, conn, options...)
		if _, publish := request.(*pubsubpb.PublishRequest); publish && err == nil && attempts.Load() == 3 {
			return status.Error(codes.Unavailable, "publish acknowledgment lost")
		}
		return err
	}
	sink, err := OpenPush(test.Context(), "parking", topic, time.Second, 5, 30*time.Second,
		option.WithEndpoint(server.Addr), option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		option.WithGRPCDialOption(grpc.WithUnaryInterceptor(dropAck)))
	if err != nil {
		test.Fatal(err)
	}
	cleanupTopic(test, sink)
	checkAcknowledgmentSequence(test, sink, event, delivery, attempts.Load, func() int64 {
		return int64(len(server.Messages()))
	})
}

func checkBrokerAcknowledgment(test *testing.T, event platform.Outbound) {
	test.Helper()
	const topic = "tariff-changes"
	delivery := platform.Delivery{Sink: "tariff-broker"}
	broker := sarama.NewMockBroker(test, 1)
	test.Cleanup(broker.Close)
	produce := func(code sarama.KError) *sarama.MockProduceResponse {
		return sarama.NewMockProduceResponse(test).SetError(topic, 0, code)
	}
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest": sarama.NewMockMetadataResponse(test).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(topic, 0, broker.BrokerID()),
		"ProduceRequest": sarama.NewMockSequence(
			produce(sarama.ErrTopicAuthorizationFailed),
			produce(sarama.ErrNotLeaderForPartition),
			produce(sarama.ErrNotEnoughReplicasAfterAppend),
			produce(sarama.ErrNoError),
		),
	})
	config := sarama.NewConfig()
	config.Version = sarama.V0_11_0_0
	config.ApiVersionsRequest = false
	producer := mocks.NewSyncProducer(test, config)
	test.Cleanup(func() {
		if err := producer.Close(); err != nil {
			test.Error(err)
		}
	})
	for range 4 {
		producer.ExpectSendMessageWithMessageCheckerFunctionAndSucceed(func(message *sarama.ProducerMessage) error {
			if message.Key == nil {
				return errors.New("missing Kafka message key")
			}
			key, err := message.Key.Encode()
			if err != nil {
				return err
			}
			body, err := message.Value.Encode()
			if err != nil {
				return err
			}
			headers := make(map[string]string, len(message.Headers))
			for _, header := range message.Headers {
				headers[string(header.Key)] = string(header.Value)
			}
			if message.Topic != topic || string(key) != "tariff-42:tariff-broker" || string(body) != string(event.Body) ||
				headers["event-id"] != event.ID || headers["sink"] != delivery.Sink || headers["trace-id"] != event.TraceID {
				return fmt.Errorf("unexpected Kafka record: topic %q, key %q, headers %v, body %q", message.Topic, key, headers, body)
			}
			return nil
		})
	}
	config.Producer.Interceptors = []sarama.ProducerInterceptor{mockAdmission{producer}}
	sink, err := OpenBroker([]string{broker.Addr()}, config, topic, time.Second, 5, 30*time.Second)
	if err != nil {
		test.Fatal(err)
	}
	cleanupTopic(test, sink)
	attempts := func() int64 {
		var count int64
		for _, exchange := range broker.History() {
			if _, ok := exchange.Request.(*sarama.ProduceRequest); ok {
				count++
			}
		}
		return count
	}
	accepted := func() int64 {
		var count int64
		for _, exchange := range broker.History() {
			if response, ok := exchange.Response.(*sarama.ProduceResponse); ok {
				// The after-append response reports a stored record without the required replica acknowledgment.
				block := response.GetBlock(topic, 0)
				if block != nil && (block.Err == sarama.ErrNotEnoughReplicasAfterAppend || block.Err == sarama.ErrNoError) {
					count++
				}
			}
		}
		return count
	}
	checkAcknowledgmentSequence(test, sink, event, delivery, attempts, accepted)
}

func checkAcknowledgmentSequence(test *testing.T, sink platform.Sink, event platform.Outbound, delivery platform.Delivery, attempts, accepted func() int64) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	for index, want := range []error{platform.ErrRejected, platform.ErrUnavailable, platform.ErrUnavailable, nil} {
		delivery.Attempt = index + 1
		if err := sink.Send(ctx, event, delivery); !errors.Is(err, want) {
			test.Fatalf("send %d = %v, want %v", delivery.Attempt, err, want)
		}
		if count := attempts(); count != int64(delivery.Attempt) {
			test.Fatalf("after send %d, transport attempts = %d", delivery.Attempt, count)
		}
		if count, wantAccepted := accepted(), int64(max(0, delivery.Attempt-2)); count != wantAccepted {
			test.Fatalf("after send %d, accepted events = %d, want %d", delivery.Attempt, count, wantAccepted)
		}
	}
}

func cleanupTopic(test *testing.T, sink *TopicSink) {
	test.Helper()
	test.Cleanup(func() {
		if err := sink.Close(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
}
