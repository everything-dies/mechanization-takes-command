package factory

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestSerializableRetriesOnlySQLState40001 checks retry selection and exhaustion.
func TestSerializableRetriesOnlySQLState40001(test *testing.T) {
	runtime := New(platform.Dependencies{})
	for _, fixture := range []struct {
		state        string
		retries      int
		wantAttempts int
		wantStatus   int
	}{
		{"40001", 1, 2, http.StatusOK},
		{"40001", 0, 1, http.StatusConflict},
		{"40P01", 1, 1, http.StatusInternalServerError},
		{"23505", 1, 1, http.StatusInternalServerError},
	} {
		test.Run(fmt.Sprintf("%s/%d", fixture.state, fixture.retries), func(test *testing.T) {
			attempts := 0
			err := runtime.retrySerializable(test.Context(), fixture.retries, func() error {
				attempts++
				if attempts == 1 {
					return fmt.Errorf("commit: %w", &pgconn.PgError{Code: fixture.state})
				}
				return nil
			})
			status, _ := Answer(err)
			if attempts != fixture.wantAttempts || status != fixture.wantStatus {
				test.Errorf("attempts = %d, status = %d (%v), want %d and %d", attempts, status, err, fixture.wantAttempts, fixture.wantStatus)
			}
		})
	}
}

// TestSerializableReplayStoresOnlyTheCommittedAttempt checks rollback and idempotent replay.
func TestSerializableReplayStoresOnlyTheCommittedAttempt(test *testing.T) {
	pool := storetest.New(test)
	database := postgres.New(pool)
	deps := platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"clerk": {UserID: "clerk", Tenant: "lisbon"}}}
	attempts := 0
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		service.FeatureEvents["reorder"] = []string{"reordered"}
		return Serve(runtime, service, Endpoint[struct{}, struct{}, int]{
			Name: "reorder", Route: "PUT /reorder", Isolation: platform.Serializable, Retries: 1, Idempotent: true,
			Validate:  func(struct{}) error { return nil },
			Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(_ context.Context, env Env, _, _ struct{}) (int, error) {
				attempts++
				if _, err := env.Tx.Put("ordering", "positions", attempts, platform.Absent); err != nil {
					return 0, err
				}
				if err := env.Publish("reordered", attempts); err != nil {
					return 0, err
				}
				if attempts == 1 {
					return 0, &pgconn.PgError{Code: "40001"}
				}
				return attempts, nil
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for range 2 {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodPut, "/reorder", nil)
		request.Header.Set("Authorization", "Bearer clerk")
		request.Header.Set("Idempotency-Key", "order")
		reply := httptest.NewRecorder()
		service.HTTP.ServeHTTP(reply, request)
		if reply.Code != http.StatusOK || reply.Body.String() != "2\n" {
			test.Fatalf("reply = %d %s", reply.Code, reply.Body)
		}
	}
	messages := outboxMessages(test, pool, "reordered")
	var storedAttempt int
	if attempts != 2 || len(messages) != 1 || string(messages[0].Body) != "2" ||
		!readDocument(test, database, "lisbon", "ordering", "positions", &storedAttempt) || storedAttempt != 2 {
		test.Fatalf("attempts = %d, outbox = %+v, stored attempt = %d", attempts, messages, storedAttempt)
	}
}
