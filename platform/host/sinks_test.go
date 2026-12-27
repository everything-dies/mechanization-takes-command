package host

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHostTopicPolicies(test *testing.T) {
	test.Run("push", func(test *testing.T) {
		var requests atomic.Int64
		server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: (*publishFailures)(&requests)})
		test.Cleanup(func() {
			if err := server.Close(); err != nil {
				test.Error(err)
			}
		})
		test.Setenv("PUBSUB_EMULATOR_HOST", server.Addr)
		if _, err := server.GServer.CreateTopic(test.Context(), &pubsubpb.Topic{Name: "projects/parking/topics/tariff-changes"}); err != nil {
			test.Fatal(err)
		}
		checkTopicPolicy(test, Settings{PubSubProject: "parking", Topics: map[string]string{"tariffChanges": "tariff-changes"}},
			factory.SinkPolicy{Type: "push", Handle: "tariffChanges", Timeout: time.Second, Failures: 2, Cooldown: time.Second},
			func() int { return int(requests.Load()) })
	})
	test.Run("broker", func(test *testing.T) {
		broker := sarama.NewMockBroker(test, 1)
		test.Cleanup(broker.Close)
		const topic = "rebalance"
		produce := sarama.NewMockProduceResponse(test).SetError(topic, 0, sarama.ErrNotEnoughReplicas)
		broker.SetHandlerByMap(map[string]sarama.MockResponse{
			"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(test).SetApiKeys([]sarama.ApiVersionsResponseKey{
				{ApiKey: 0, MaxVersion: 3}, {ApiKey: 3, MaxVersion: 4}, {ApiKey: 18, MaxVersion: 3},
			}),
			"MetadataRequest": sarama.NewMockMetadataResponse(test).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(topic, 0, broker.BrokerID()),
			"ProduceRequest":  produce,
		})
		checkTopicPolicy(test, Settings{KafkaBrokers: []string{broker.Addr()}},
			factory.SinkPolicy{Type: "broker", Handle: topic, Timeout: time.Second, Failures: 3, Cooldown: time.Second},
			func() int {
				var requests int
				for _, exchange := range broker.History() {
					if _, ok := exchange.Request.(*sarama.ProduceRequest); ok {
						requests++
					}
				}
				return requests
			})
	})
}

type publishFailures atomic.Int64

func (failures *publishFailures) React(any) (bool, any, error) {
	(*atomic.Int64)(failures).Add(1)
	return true, &pubsubpb.PublishResponse{}, status.Error(codes.Unavailable, "publisher down")
}

func checkTopicPolicy(test *testing.T, settings Settings, policy factory.SinkPolicy, requests func() int) {
	test.Helper()
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	sink, err := openTopic(ctx, settings, policy)
	if err != nil {
		test.Fatal(err)
	}
	defer func() {
		if err := sink.Close(ctx); err != nil {
			test.Error(err)
		}
	}()
	send := func() {
		test.Helper()
		if err := sink.Send(ctx, platform.Outbound{ID: "day-rate", Body: []byte(`{"tariff":"day-rate"}`)}, platform.Delivery{Sink: policy.Handle}); !errors.Is(err, platform.ErrUnavailable) {
			test.Fatalf("%s send = %v, want unavailable", policy.Type, err)
		}
	}
	for i := 1; i <= policy.Failures+1; i++ {
		send()
		if want, count := min(i, policy.Failures), requests(); count != want {
			test.Fatalf("%s transport requests after send %d = %d, want %d", policy.Type, i, count, want)
		}
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for requests() == policy.Failures {
		select {
		case <-ctx.Done():
			test.Fatalf("%s sent %d requests, breaker did not retry after %s", policy.Type, requests(), policy.Cooldown)
		case <-ticker.C:
			send()
		}
	}
}
