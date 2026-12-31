package host

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
)

func TestHostTopicHook(test *testing.T) {
	policy := factory.SinkPolicy{Handle: "events", Type: "push"}
	if _, _, err := openTopic(test.Context(), Settings{}, policy); err == nil || !strings.Contains(err.Error(), "Settings.OpenTopicSink") {
		test.Fatalf("missing hook: %v", err)
	}
	called := false
	settings := Settings{Topics: map[string]string{"events": "mapped"}, OpenTopicSink: func(_ context.Context, _ Settings, got factory.SinkPolicy, topic string) (platform.Sink, func(context.Context) error, error) {
		called = got.Handle == policy.Handle && topic == "mapped"
		return nil, nil, nil
	}}
	if _, _, err := openTopic(test.Context(), settings, policy); err != nil || !called {
		test.Fatalf("hook called=%v error=%v", called, err)
	}
}

type testQueue struct {
	platform.Queue
	closed *bool
}

func (queue testQueue) Run(context.Context, map[string]platform.Subscription) error { return nil }
func (queue testQueue) Close(context.Context) error                                 { *queue.closed = true; return nil }

func TestHostAdapterHooks(test *testing.T) {
	keys := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusOK, map[string][]string{"keys": {}})
	}))
	defer keys.Close()
	for _, withHooks := range []bool{false, true} {
		settings := Settings{Name: "test", ListenAddress: "127.0.0.1:0", DatabaseURL: "postgres://parking@127.0.0.1:1/parking", JWT: JWTSettings{Endpoint: keys.URL, Issuer: "issuer", Audience: "audience"}, Shutdown: time.Second, Buckets: map[string]BucketConfig{"reports": {Scope: "tenant"}}, PubSubProject: "project"}
		filesClosed, queueClosed := false, false
		if withHooks {
			settings.OpenFiles = func(_ context.Context, buckets map[string]BucketConfig) (platform.Files, func(context.Context) error, error) {
				if buckets["reports"].Scope != "tenant" {
					test.Error("bucket configuration lost")
				}
				return fake.NewFiles("reports"), func(context.Context) error { filesClosed = true; return nil }, nil
			}
			settings.OpenQueue = func(_ context.Context, project, deadLetter string) (QueueRunner, error) {
				if project != "project" {
					test.Error("project lost")
				}
				return testQueue{Queue: &fake.Queue{}, closed: &queueClosed}, nil
			}
		}
		ctx, cancel := context.WithCancel(test.Context())
		err := Run(ctx, settings, func(deps platform.Dependencies, _ *testServices) (factory.Service, error) {
			if deps.Files == nil || deps.Queue == nil {
				test.Error("adapters not installed")
			}
			return factory.Service{Start: func(context.Context) error { cancel(); return nil }}, nil
		}, nil, func(platform.Dependencies) (*testServices, error) { return &testServices{}, nil })
		cancel()
		if !withHooks {
			if err == nil || !strings.Contains(err.Error(), "Settings.OpenFiles") {
				test.Fatalf("missing files hook: %v", err)
			}
			continue
		}
		if err != nil || !filesClosed || !queueClosed {
			test.Fatalf("run: %v; files closed=%v queue closed=%v", err, filesClosed, queueClosed)
		}
	}
	settings := Settings{Name: "test", ListenAddress: "127.0.0.1:0", DatabaseURL: "postgres://parking@127.0.0.1:1/parking", JWT: JWTSettings{Endpoint: keys.URL, Issuer: "issuer", Audience: "audience"}, Shutdown: time.Second, PubSubProject: "project"}
	err := Run(test.Context(), settings, func(platform.Dependencies, *testServices) (factory.Service, error) { return factory.Service{}, nil }, nil, func(platform.Dependencies) (*testServices, error) { return &testServices{}, nil })
	if err == nil || !strings.Contains(err.Error(), "Settings.OpenQueue") {
		test.Fatalf("missing queue hook: %v", err)
	}

}
