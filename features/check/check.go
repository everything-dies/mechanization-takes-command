// Package check provides request and database fixtures for the parking examples.
package check

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/migrations"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

// Dependencies connects a fixture database to pricing officers in two cities.
func Dependencies(pool *pgxpool.Pool) platform.Dependencies {
	return platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{}, Store: postgres.New(pool, postgres.WithMigrations(migrations.Files)),
		Tokens: fake.Tokens{
			"officer":    {UserID: "ana", Tenant: "lisbon", Roles: []string{"pricing-officer"}, Grants: map[string][]string{"lisbon": {"write"}}},
			"colleague":  {UserID: "bruno", Tenant: "lisbon", Roles: []string{"pricing-officer"}, Grants: map[string][]string{"lisbon": {"write"}}},
			"other-city": {UserID: "carla", Tenant: "porto", Roles: []string{"pricing-officer"}, Grants: map[string][]string{"porto": {"write"}, "lisbon": {"read"}}},
			"observer":   {UserID: "observer", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}},
		},
	}
}

// ConsumerDependencies adds the worker adapter required by PostgreSQL delivery counts.
func ConsumerDependencies(pool *pgxpool.Pool) platform.Dependencies {
	deps := Dependencies(pool)
	deps.Jobs = postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true})
	return deps
}

// Start builds a fixture service and registers its shutdown.
func Start(test *testing.T, deps platform.Dependencies, build func(platform.Dependencies) (factory.Service, error)) factory.Service {
	test.Helper()
	service, err := build(deps)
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

// Request sends one request to the fixture and returns the recorded answer.
func Request(ctx context.Context, service factory.Service, method string, path string, token string, body string, headers ...[2]string) *httptest.ResponseRecorder {
	request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	for _, header := range headers {
		request.Header.Set(header[0], header[1])
	}
	answer := httptest.NewRecorder()
	service.HTTP.ServeHTTP(answer, request)
	return answer
}

// Decode reads a fixture's JSON answer.
func Decode[Output any](test *testing.T, response *httptest.ResponseRecorder) Output {
	test.Helper()
	var output Output
	if err := json.Unmarshal(response.Body.Bytes(), &output); err != nil {
		test.Fatal(err)
	}
	return output
}

// Deliver passes a queue message to the mounted subscription.
func Deliver(ctx context.Context, service factory.Service, message platform.Message) error {
	return service.Subscriptions[message.Topic].Handler(ctx, message)
}

// Body encodes an event for queue delivery.
func Body(test *testing.T, event any) json.RawMessage {
	test.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		test.Fatal(err)
	}
	return body
}

// Transaction runs a fixture operation in one city.
func Transaction(test *testing.T, database platform.Store, city string, work func(platform.Tx) error) {
	test.Helper()
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: city}, work); err != nil {
		test.Fatal(err)
	}
}

// Tariff seeds a city tariff at version one.
func Tariff(test *testing.T, deps platform.Dependencies, city string) {
	test.Helper()
	tariff := tables.Tariff{ID: "central", Name: "Central", Status: "active"}
	tariff.UpdatedAt.Time, tariff.UpdatedAt.Valid = deps.Clock.Now(), true
	Transaction(test, deps.Store, city, func(tx platform.Tx) error {
		_, err := tables.Tariffs.Put(test.Context(), tx, tariff, platform.Absent)
		return err
	})
}

// Outbox reads committed messages without requiring a broker relay.
func Outbox(test *testing.T, pool *pgxpool.Pool, topic string) []platform.Message {
	test.Helper()
	var messages []platform.Message
	ctx := test.Context()
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", platform.EveryTenant); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "SELECT id, topic, body, trace_id, tenant, region, attempt FROM public.outbox_messages WHERE topic = $1", topic)
		if err != nil {
			return err
		}
		messages, err = pgx.CollectRows(rows, pgx.RowToStructByPos[platform.Message])
		return err
	})
	if err != nil {
		test.Fatal(err)
	}
	return messages
}

// Zone seeds a city parking zone.
func Zone(test *testing.T, deps platform.Dependencies, city string) {
	test.Helper()
	boundary, err := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}`))
	if err != nil {
		test.Fatal(err)
	}
	zone := tables.Zone{ID: "central", Name: "Central", Boundary: boundary}
	Transaction(test, deps.Store, city, func(tx platform.Tx) error {
		_, err := tables.Zones.Put(test.Context(), tx, zone, platform.Absent)
		return err
	})
}
