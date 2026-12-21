package outbox

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestPushSinkPolicy(test *testing.T) {
	test.Run("timeout", func(test *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{}, 1)
		defer close(release)
		sink := openPushPolicyTestSink(test, 250*time.Millisecond, 3, func() error {
			started <- struct{}{}
			<-release
			return nil
		})
		ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
		defer cancel()
		if err := sink.Send(ctx, platform.Outbound{}, platform.Delivery{}); !errors.Is(err, platform.ErrTimeout) || ctx.Err() != nil {
			test.Fatalf("Send = %v, caller context = %v, want the sink timeout", err, ctx.Err())
		}
		select {
		case <-started:
		case <-ctx.Done():
			test.Fatal("Publish did not reach the fake topic")
		}
	})
	test.Run("breaker", func(test *testing.T) {
		var sends atomic.Int32
		const failures = 2
		sink := openPushPolicyTestSink(test, 5*time.Second, failures, func() error {
			sends.Add(1)
			return status.Error(codes.Unavailable, "temporarily unavailable")
		})
		for i := range failures + 1 {
			if err := sink.Send(test.Context(), platform.Outbound{}, platform.Delivery{}); !errors.Is(err, platform.ErrUnavailable) {
				test.Fatalf("Send %d = %v, want unavailable", i+1, err)
			}
			if count := int(sends.Load()); count != min(i+1, failures) {
				test.Fatalf("after send %d, Publish calls = %d, want %d", i+1, count, min(i+1, failures))
			}
		}
	})
}

type policyPublisher struct {
	pubsubpb.UnimplementedPublisherServer
	publish func() error
}

func (server policyPublisher) Publish(context.Context, *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	return &pubsubpb.PublishResponse{MessageIds: []string{"ack"}}, server.publish()
}

func openPushPolicyTestSink(test *testing.T, timeout time.Duration, failures int, publish func() error) *TopicSink {
	test.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(server, policyPublisher{publish: publish})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	test.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			test.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///parking-pubsub",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		test.Fatal(err)
	}
	sink, err := OpenPush(test.Context(), "parking", "tariff-changes", timeout, failures, time.Minute,
		option.WithGRPCConn(conn), option.WithoutAuthentication())
	if err != nil {
		_ = conn.Close()
		test.Fatal(err)
	}
	cleanupTopic(test, sink)
	return sink
}

func TestSinkSingleAttempt(test *testing.T) {
	const topic = "tariff-changes"
	event := platform.Outbound{ID: "tariff-1", Topic: "tariff.approved", Body: []byte(`{"tariff":"t1"}`)}
	for _, fail := range []bool{false, true} {
		result := "success"
		if fail {
			result = "failure"
		}
		test.Run("push/"+result, func(test *testing.T) {
			var attempts atomic.Int32
			server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: publishReactor(func(request *pubsubpb.PublishRequest) (bool, any, error) {
				if count := attempts.Add(1); fail && count == 1 {
					return true, &pubsubpb.PublishResponse{}, status.Error(codes.Unavailable, "temporarily unavailable")
				}
				if len(request.Messages) != 1 || string(request.Messages[0].Data) != string(event.Body) || request.Messages[0].Attributes[messageIDKey] != event.ID {
					test.Errorf("unexpected publish request: %v", request)
				}
				return true, &pubsubpb.PublishResponse{MessageIds: []string{"ack"}}, nil
			})})
			test.Cleanup(func() {
				if err := server.Close(); err != nil {
					test.Error(err)
				}
			})
			sink, err := OpenPush(test.Context(), "parking", topic, time.Second, 5, 30*time.Second,
				option.WithEndpoint(server.Addr), option.WithoutAuthentication(),
				option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
			if err != nil {
				test.Fatal(err)
			}
			checkSend(test, sink, event, fail)
			if count := attempts.Load(); count != 1 {
				test.Errorf("Publish RPC attempts = %d, want 1", count)
			}
		})
		test.Run("broker/"+result, func(test *testing.T) {
			broker := sarama.NewMockBroker(test, 1)
			test.Cleanup(broker.Close)
			var reply sarama.MockResponse = sarama.NewMockProduceResponse(test).SetError(topic, 0, sarama.ErrNoError)
			if fail {
				refusal := sarama.NewMockProduceResponse(test).SetError(topic, 0, sarama.ErrNotLeaderForPartition)
				reply = sarama.NewMockSequence(refusal, reply)
			}
			broker.SetHandlerByMap(map[string]sarama.MockResponse{
				"MetadataRequest": sarama.NewMockMetadataResponse(test).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(topic, 0, broker.BrokerID()),
				"ProduceRequest":  reply,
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
				if message.Topic != topic || string(key) != event.ID || string(body) != string(event.Body) {
					return fmt.Errorf("unexpected Kafka message on %q, key %q, body %q", message.Topic, key, body)
				}
				return nil
			})
			config.Producer.Interceptors = []sarama.ProducerInterceptor{mockAdmission{producer}}
			sink, err := OpenBroker([]string{broker.Addr()}, config, topic, time.Second, 5, 30*time.Second)
			if err != nil {
				test.Fatal(err)
			}
			checkSend(test, sink, event, fail)
			var attempts int
			for _, exchange := range broker.History() {
				if _, ok := exchange.Request.(*sarama.ProduceRequest); ok {
					attempts++
				}
			}
			if attempts != 1 {
				test.Errorf("Produce requests = %d, want 1", attempts)
			}
		})
	}
}

type publishReactor func(*pubsubpb.PublishRequest) (bool, any, error)

func (reactor publishReactor) React(request any) (bool, any, error) {
	return reactor(request.(*pubsubpb.PublishRequest))
}

type mockAdmission struct{ producer *mocks.SyncProducer }

func (mock mockAdmission) OnSend(message *sarama.ProducerMessage) {
	copyMessage := *message
	// Sarama's mock checks the driver's message while the mock broker counts wire requests.
	_, _, _ = mock.producer.SendMessage(&copyMessage)
}

func checkSend(test *testing.T, sink *TopicSink, event platform.Outbound, fail bool) {
	test.Helper()
	defer func() {
		if err := sink.Close(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	}()
	err := sink.Send(test.Context(), event, platform.Delivery{})
	if (err != nil) != fail || errors.Is(err, context.DeadlineExceeded) {
		test.Errorf("Send error = %v, want failure = %v", err, fail)
	}
}
