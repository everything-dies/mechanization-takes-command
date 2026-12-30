package host

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type testServices struct{ platform.Sink }

func (services *testServices) HTTPSink(name string) (platform.Sink, bool) {
	return services, name == "events"
}

func TestRunStopsTheService(test *testing.T) {
	keys := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusOK, map[string][]string{"keys": {}})
	}))
	test.Cleanup(keys.Close)
	settings := Settings{
		Name: "parking-west", ListenAddress: "127.0.0.1:0", DatabaseURL: "postgres://parking@127.0.0.1:1/parking",
		JWT:      JWTSettings{Endpoint: keys.URL, Issuer: "https://parking.example", Audience: "parking"},
		Shutdown: 200 * time.Millisecond,
	}
	configure := func(platform.Dependencies) (*testServices, error) { return &testServices{}, nil }
	policies := map[string]factory.SinkPolicy{"notifications": {Type: "http", Handle: "events"}}
	refused := errors.New("the tariff board is closed")
	for _, entry := range []struct {
		name  string
		start error
		stop  func(context.Context) error
		want  error
	}{
		{"finished work", nil, func(context.Context) error { return nil }, nil},
		{"failed stop", nil, func(context.Context) error { return refused }, refused},
		{"work without an end", nil, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, context.DeadlineExceeded},
		{"failed start", refused, func(context.Context) error { return nil }, refused},
	} {
		test.Run(entry.name, func(test *testing.T) {
			ctx, cancel := context.WithCancel(test.Context())
			defer cancel()
			var stops int
			err := Run(ctx, settings, func(deps platform.Dependencies, services *testServices) (factory.Service, error) {
				if sink, ok := deps.Sinks.Lookup("notifications"); !ok || sink != services {
					test.Error("the HTTP sink and service builder received different handles")
				}
				return factory.Service{
					Start: func(context.Context) error { cancel(); return entry.start },
					Stop: func(ctx context.Context) error {
						stops++
						if _, limited := ctx.Deadline(); !limited || ctx.Err() != nil {
							test.Errorf("stop context has a deadline = %t, error = %v, want an open context with a deadline", limited, ctx.Err())
						}
						return entry.stop(ctx)
					},
				}, nil
			}, policies, configure)
			if !errors.Is(err, entry.want) {
				test.Errorf("Run gave %v, want %v", err, entry.want)
			}
			if stops != 1 {
				test.Errorf("Run stopped the service %d times, want 1", stops)
			}
		})
	}
}

func TestDrainDelay(test *testing.T) {
	start := time.Now()
	drain(test.Context(), 30*time.Millisecond)
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		test.Fatalf("drain returned after %v", elapsed)
	}
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	start = time.Now()
	drain(ctx, time.Second)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		test.Fatalf("canceled drain took %v", elapsed)
	}
}
