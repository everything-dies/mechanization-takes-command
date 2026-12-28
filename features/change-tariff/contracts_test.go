package changetariff

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestAnotherCityTariffReturns404(test *testing.T) {
	deps := parking(test, "porto")
	service, err := NewService(deps)
	start(test, service, err)
	response := change(test.Context(), service, http.MethodPut, "/cities/lisbon/tariffs/central", `"1"`)
	if response.Code != http.StatusNotFound {
		test.Fatalf("status = %d, body = %s", response.Code, response.Body)
	}
}

func TestStaleTariffVersionReturns412(test *testing.T) {
	deps := parking(test, "lisbon")
	service, err := NewService(deps)
	start(test, service, err)
	const route = "/cities/lisbon/tariffs/central"
	response := change(test.Context(), service, http.MethodPut, route, `"1"`)
	if response.Code != http.StatusOK || response.Header().Get("ETag") != `"2"` {
		test.Fatalf("fresh change = %d, ETag = %q, body = %s", response.Code, response.Header().Get("ETag"), response.Body)
	}
	response = change(test.Context(), service, http.MethodPut, route, `"1"`)
	if response.Code != http.StatusPreconditionFailed {
		test.Fatalf("stale change = %d, body = %s", response.Code, response.Body)
	}
}

func TestOnlyOneConcurrentTariffClaimWins(test *testing.T) {
	deps := parking(test, "lisbon")
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.Serve(runtime, service, factory.Endpoint[Input, Resource, Output]{
			Name: "claim-tariff", Route: "POST /cities/{city}/tariffs/{id}/claim", Permission: "write",
			Tenant:   factory.TenantSource{From: "path", Param: "city"},
			Resource: &factory.Source{Param: "id"},
			Row:      factory.RowResource(tables.Tariffs, tariffIdentity),
			Validate: Validate, Authorize: Authorize,
			Claim: func(_ context.Context, _ factory.Env, tariff Resource, _ Input) (Resource, Output, error) {
				if tariff.Status != "draft" {
					return tariff, Output{}, factory.Conflict("this tariff has already been claimed")
				}
				tariff.Status = "active"
				return tariff, Output{ID: tariff.ID}, nil
			},
		})
	})
	start(test, service, err)
	begin := make(chan struct{})
	statuses := make(chan int, 2)
	for range 2 {
		go func() {
			<-begin
			statuses <- change(test.Context(), service, http.MethodPost, "/cities/lisbon/tariffs/central/claim", "").Code
		}()
	}
	close(begin)
	first, second := <-statuses, <-statuses
	if first > second {
		first, second = second, first
	}
	if first != http.StatusOK || second != http.StatusConflict {
		test.Fatalf("concurrent claims returned %d and %d", first, second)
	}
}

func TestReadOnlyTariffWorkCannotWrite(test *testing.T) {
	deps := parking(test, "lisbon", "overflow")
	var writeError, scanError error
	service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
		return factory.Serve(runtime, service, factory.Endpoint[Input, Resource, Output]{
			Name: "preview-tariff", Route: "POST /cities/{city}/tariffs/{id}/preview", Permission: "read",
			Tenant:   factory.TenantSource{From: "path", Param: "city"},
			Resource: &factory.Source{Param: "id"},
			Row:      factory.RowResource(tables.Tariffs, tariffIdentity),
			ReadOnly: true, Scan: 1, Validate: Validate, Authorize: Authorize,
			Steps: func(ctx context.Context, env factory.Env, tariff Resource, input Input) (Output, error) {
				if tariff.ID != "central" {
					return Output{}, fmt.Errorf("loaded tariff ID = %q", tariff.ID)
				}
				_, scanError = tables.Tariffs.Find(ctx, env.Tx, store.All[tables.Tariff]())
				tariff.Name = input.Name
				_, writeError = tables.Tariffs.Put(ctx, env.Tx, tariff, tariff.Version)
				return Output{}, writeError
			},
		})
	})
	start(test, service, err)
	response := change(test.Context(), service, http.MethodPost, "/cities/lisbon/tariffs/central/preview", "")
	if !errors.Is(scanError, store.ErrScanLimit) {
		test.Errorf("Find with scan 1 = %v", scanError)
	}
	var databaseError *pgconn.PgError
	if response.Code == http.StatusOK || !errors.As(writeError, &databaseError) || databaseError.Code != "25006" {
		test.Fatalf("read-only write = %v, status = %d, body = %s", writeError, response.Code, response.Body)
	}
}

func tariffIdentity(tariff Resource) (string, int64) { return tariff.ID, tariff.Version }

func parking(test *testing.T, city string, additional ...string) platform.Dependencies {
	test.Helper()
	deps := platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{}, Store: postgres.New(storetest.New(test)),
		Tokens: fake.Tokens{"clerk": {Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"write"}}}},
	}
	if err := deps.Store.Transaction(test.Context(), platform.TxOptions{Tenant: city}, func(tx platform.Tx) error {
		for _, id := range append([]string{"central"}, additional...) {
			row := tables.Tariff{ID: id, Name: "Central", Status: "draft"}
			row.UpdatedAt.Time, row.UpdatedAt.Valid = deps.Clock.Now(), true
			if _, err := tables.Tariffs.Put(test.Context(), tx, row, platform.Absent); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	return deps
}

func start(test *testing.T, service factory.Service, err error) {
	test.Helper()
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
}

func change(ctx context.Context, service factory.Service, method string, path string, version string) *httptest.ResponseRecorder {
	request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(`{"name":"Market"}`))
	request.Header.Set("Authorization", "Bearer clerk")
	if version != "" {
		request.Header.Set("If-Match", version)
	}
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	return response
}
