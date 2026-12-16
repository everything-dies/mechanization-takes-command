package factory

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/flags"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
)

func TestFlagSnapshotSurvivesAProviderChange(test *testing.T) {
	evaluate := func(_ memprovider.InMemoryFlag, target openfeature.FlattenedContext) (any, openfeature.ProviderResolutionDetail) {
		return target["tenant"] == "lisbon" && target["region"] == "portugal", openfeature.ProviderResolutionDetail{}
	}
	provider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
		flags.EventSurcharge.Name(): {State: memprovider.Enabled, ContextEvaluator: &evaluate},
	})
	deps := platform.Dependencies{
		Deployment: platform.Deployment{Region: "portugal"}, Flags: flagClient(test, provider),
		Store: newPostgresStore(test), Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"clerk": {Tenant: "porto", Grants: map[string][]string{"lisbon": {"write"}}}},
	}
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, bool]{
			Name: "preview-tariff", Route: "POST /cities/{city}/tariffs/preview", Permission: "write",
			Tenant: TenantSource{From: "path", Param: "city"}, Flags: []string{flags.EventSurcharge.Name()},
			Validate: func(struct{}) error { return nil },
			Restrict: func(snapshot Flags, _ struct{}) error {
				if !snapshot.On(flags.EventSurcharge) {
					return Forbidden("event surcharge")
				}
				provider.UpdateFlags(map[string]memprovider.InMemoryFlag{
					flags.EventSurcharge.Name(): {State: memprovider.Enabled, DefaultVariant: "off", Variants: map[string]any{"off": false}},
				})
				return nil
			},
			Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(_ context.Context, env Env, _, _ struct{}) (bool, error) {
				return env.Flags.On(flags.EventSurcharge), nil
			},
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	first := tenantRequest(test, service, http.MethodPost, "/cities/lisbon/tariffs/preview", "clerk")
	if first.Code != http.StatusOK || strings.TrimSpace(first.Body.String()) != "true" {
		test.Fatalf("in-flight request: %d %s", first.Code, first.Body)
	}
	if next := tenantRequest(test, service, http.MethodPost, "/cities/lisbon/tariffs/preview", "clerk"); next.Code != http.StatusForbidden {
		test.Fatalf("next request: %d %s", next.Code, next.Body)
	}
}

func TestFlagProviderErrorUsesAndCountsTheDefault(test *testing.T) {
	provider := memprovider.NewInMemoryProvider(nil)
	runtime := New(platform.Dependencies{Flags: flagClient(test, provider)})
	snapshot := runtime.flags(test.Context(), "lisbon", []string{flags.EventSurcharge.Name()})
	if first, second := snapshot.On(flags.EventSurcharge), snapshot.On(flags.EventSurcharge); first || second || runtime.flagDefaults.Load() != 1 {
		test.Fatalf("default reads = %v and %v, count = %d", first, second, runtime.flagDefaults.Load())
	}
}

func TestFlagServiceRequiresAValidInitialDataset(test *testing.T) {
	for _, dataset := range []string{"", `{"event-surcharge":{}}`} {
		service, err := Build(platform.Dependencies{Files: flagFile{dataset: dataset}}, func(runtime *Runtime, service *Service) error {
			return Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
				Name: "preview-tariff", Route: "GET /tariffs", Flags: []string{flags.EventSurcharge.Name()},
				Validate:  func(struct{}) error { return nil },
				Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
				Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) {
					return struct{}{}, nil
				},
			})
		})
		if err != nil {
			test.Fatal(err)
		}
		if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "load flag dataset") {
			test.Fatalf("Start = %v", err)
		}
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/tariffs", nil))
		if response.Code != http.StatusNotFound {
			test.Fatalf("route published without a valid dataset: %d", response.Code)
		}
	}
}

func TestAskOnlyFlagServiceWaitsForItsInitialDataset(test *testing.T) {
	service, err := Build(platform.Dependencies{Files: flagFile{}}, func(runtime *Runtime, service *Service) error {
		return Ask(runtime, service, AskEndpoint[struct{}, struct{}]{
			Name: "preview-tariff", Route: "GET /tariffs", Flags: []string{flags.EventSurcharge.Name()},
			Validate:  func(struct{}) error { return nil },
			Restrict:  func(Flags, struct{}) error { return nil },
			Authorize: func(platform.Identity, struct{}) error { return nil },
			Ask:       func(context.Context, Services, struct{}) (struct{}, error) { return struct{}{}, nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "load flag dataset") {
		test.Fatalf("Start before first flag dataset = %v", err)
	}
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/tariffs", nil))
	if response.Code != http.StatusNotFound {
		test.Fatalf("ask route published before first dataset: %d", response.Code)
	}
}

func flagClient(test *testing.T, provider *memprovider.InMemoryProvider) *openfeature.Client {
	test.Helper()
	api := isolated.NewAPI()
	if err := api.SetProviderAndWait(test.Context(), provider); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := api.Shutdown(context.WithoutCancel(test.Context())); err != nil {
			test.Error(err)
		}
	})
	return api.NewClient()
}

type flagFile struct {
	platform.Files
	dataset string
}

func (file flagFile) Open(context.Context, string, string) (io.ReadCloser, platform.FileInfo, error) {
	if file.dataset == "" {
		return nil, platform.FileInfo{}, errors.New("missing dataset")
	}
	return io.NopCloser(strings.NewReader(file.dataset)), platform.FileInfo{}, nil
}
