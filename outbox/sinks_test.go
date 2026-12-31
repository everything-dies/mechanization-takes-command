package outbox

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"golang.org/x/oauth2"
)

func TestSinkIdentityAndAcknowledgment(test *testing.T) {
	event := platform.Outbound{ID: "tariff-42", Topic: "tariff.approved", TraceID: "trace-9", Body: []byte(`{"tariff":"t1"}`)}
	test.Run("http", func(test *testing.T) { checkHTTPAcknowledgment(test, event) })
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
