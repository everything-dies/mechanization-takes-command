package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	setupcity "github.com/fernandocamargo/contracts-experiment/service-contracts/features/set-up-city"
	showtariff "github.com/fernandocamargo/contracts-experiment/service-contracts/features/show-tariff"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/riverqueue/river"
)

func TestTrackedCitySetup(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test,
		`INSERT INTO public.tenants (id, region, name) VALUES ('porto', 'iberia', 'Private city name')`,
		`INSERT INTO public.tariffs (tenant, id, name, status, updated_at)
		 VALUES ('porto', 'central', 'Private Porto tariff', 'active', now())`)
	deps := platform.Dependencies{
		Deployment: platform.Deployment{Region: "iberia"}, Store: postgres.New(pool),
		Jobs:       postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
		Operations: postgres.Operations{}, Logger: &fake.Logger{}, Clock: fake.NewClock(),
		Tokens: fake.Tokens{
			"admin":       {UserID: "ana", Tenant: "porto", Roles: []string{"regional-admin"}},
			"other-admin": {UserID: "rui", Roles: []string{"regional-admin"}},
			"city-reader": {UserID: "ana", Tenant: "porto", Grants: map[string][]string{"porto": {"read"}}},
			"new-reader":  {UserID: "eva", Tenant: "lisbon", Grants: map[string][]string{"lisbon": {"read"}}},
		},
	}
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return app.Build(deps, setupcity.Mount, showtariff.Mount)
	})

	const body = `{"id":"lisbon","name":"New Lisbon","region":"another-region"}`
	if refused := check.Request(ctx, service, http.MethodPost, "/cities", "city-reader", body); refused.Code != http.StatusForbidden {
		test.Fatalf("city reader submission = %d, %s", refused.Code, refused.Body)
	}
	accepted := check.Request(ctx, service, http.MethodPost, "/cities", "admin", body)
	location := accepted.Header().Get("Location")
	id := strings.TrimPrefix(location, "/regional/cities/operations/")
	if accepted.Code != http.StatusAccepted || id == "" || id == location {
		test.Fatalf("submission = %d, Location %q, %s", accepted.Code, location, accepted.Body)
	}
	if refused := check.Request(ctx, service, http.MethodGet, location, "city-reader", ""); refused.Code != http.StatusForbidden {
		test.Fatalf("city reader status = %d, %s", refused.Code, refused.Body)
	}

	waitForCitySetup(test, ctx, service, location, id)

	test.Run("another region gets no status", func(test *testing.T) {
		otherRegion := deps
		otherRegion.Region = "central-europe"
		otherRegion.Jobs = admissionJobs{postgres.NewWorkerJobs(pool, river.Config{TestOnly: true})}
		other := check.Start(test, otherRegion, setupcity.NewService)
		response := check.Request(ctx, other, http.MethodGet, location, "other-admin", "")
		if response.Code != http.StatusNotFound {
			test.Fatalf("other region status = %d, %s", response.Code, response.Body)
		}
	})

	var name, region string
	if err := pool.QueryRow(ctx, "SELECT name, region FROM public.tenants WHERE id = 'lisbon'").Scan(&name, &region); err != nil {
		test.Fatal(err)
	}
	if name != "New Lisbon" || region != deps.Region {
		test.Errorf("new city = %q in region %q", name, region)
	}
	audits := check.Outbox(test, pool, "audit")
	if len(audits) != 1 || audits[0].Tenant != platform.RegionalTenant || audits[0].Region != deps.Region {
		test.Fatalf("city setup audit = %+v", audits)
	}
	var audit struct {
		Subject string `json:"subject"`
	}
	if err := json.Unmarshal(audits[0].Body, &audit); err != nil {
		test.Fatalf("decode city setup audit: %v", err)
	}
	if audit.Subject != "tenants/lisbon" {
		test.Errorf("city setup audit subject = %q", audit.Subject)
	}

	porto := check.Request(ctx, service, http.MethodGet, "/cities/porto/tariffs/central", "city-reader", "")
	if porto.Code != http.StatusOK || !strings.Contains(porto.Body.String(), "Private Porto tariff") ||
		strings.Contains(porto.Body.String(), "New Lisbon") {
		test.Errorf("Porto tariff after city setup = %d, %s", porto.Code, porto.Body)
	}
	lisbon := check.Request(ctx, service, http.MethodGet, "/cities/lisbon/tariffs/central", "new-reader", "")
	if lisbon.Code != http.StatusNotFound {
		test.Errorf("new city read of Porto's tariff key = %d, %s", lisbon.Code, lisbon.Body)
	}
	check.Tariff(test, deps, "lisbon")
	lisbon = check.Request(ctx, service, http.MethodGet, "/cities/lisbon/tariffs/central", "new-reader", "")
	if lisbon.Code != http.StatusOK || check.Decode[showtariff.Output](test, lisbon).Name != "Central" {
		test.Errorf("new city tariff = %d, %s", lisbon.Code, lisbon.Body)
	}
	foreign := check.Request(ctx, service, http.MethodGet, "/cities/lisbon/tariffs/central", "city-reader", "")
	if foreign.Code != http.StatusForbidden {
		test.Errorf("Porto reader accessed the new city's tariff = %d, %s", foreign.Code, foreign.Body)
	}
}

func TestUndeclaredTenantsWriteRollsBack(test *testing.T) {
	const revision = "uncommitted"
	pool := storetest.New(test)
	deps := check.Dependencies(pool)
	deps.Region = "iberia"
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
			return factory.Serve(runtime, service, factory.Endpoint[setupcity.Input, struct{}, struct{}]{
				Name: "save-tariff-revision", Route: "POST /tariff-revisions", Permission: "write",
				Validate:  setupcity.Validate,
				Authorize: func(platform.Identity, struct{}, setupcity.Input) error { return nil },
				Steps: func(ctx context.Context, env factory.Env, _ struct{}, input setupcity.Input) (struct{}, error) {
					if _, err := env.Tx.Put("tariff-revisions", revision, []tables.Tariff{}, platform.Absent); err != nil {
						return struct{}{}, err
					}
					return struct{}{}, setupcity.Process(ctx, env, input)
				},
			})
		})
	})
	ctx := test.Context()
	response := check.Request(ctx, service, http.MethodPost, "/tariff-revisions", "officer", `{"id":"porto","name":"Porto"}`)
	if response.Code != http.StatusUnprocessableEntity {
		test.Fatalf("undeclared tenants write = %d, %s", response.Code, response.Body)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		if _, err := tables.Tenants.Get(ctx, tx, "porto"); !errors.Is(err, platform.ErrNotFound) {
			test.Errorf("city lookup after refused write = %v, want not found", err)
		}
		var tariffs []tables.Tariff
		if _, err := tx.Get("tariff-revisions", revision, &tariffs); !errors.Is(err, platform.ErrNotFound) {
			test.Errorf("revision lookup after refused write = %v, want not found", err)
		}
		return nil
	})
}

func waitForCitySetup(test *testing.T, ctx context.Context, service factory.Service, location, id string) {
	test.Helper()
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		response := check.Request(ctx, service, http.MethodGet, location, "other-admin", "")
		if response.Code != http.StatusOK {
			test.Fatalf("regional status = %d, %s", response.Code, response.Body)
		}
		status := check.Decode[platform.Status](test, response)
		if status.ID != id || strings.Contains(response.Body.String(), "Private") ||
			strings.Contains(response.Body.String(), "New Lisbon") {
			test.Fatalf("regional status disclosed city data or returned the wrong operation: %s", response.Body)
		}
		switch status.State {
		case "succeeded":
			return
		case "queued", "running":
		default:
			test.Fatalf("city setup status = %s", response.Body)
		}
		select {
		case <-ctx.Done():
			test.Fatalf("city setup did not finish: %v", ctx.Err())
		case <-ticks.C:
		}
	}
}
