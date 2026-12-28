package factory

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
		runtime.FlagDefault = flags.Default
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
	runtime.FlagDefault = flags.Default
	snapshot := runtime.flags(test.Context(), "lisbon", []string{flags.EventSurcharge.Name()})
	if first, second := snapshot.On(flags.EventSurcharge), snapshot.On(flags.EventSurcharge); first || second || runtime.flagDefaults.Load() != 1 {
		test.Fatalf("default reads = %v and %v, count = %d", first, second, runtime.flagDefaults.Load())
	}
}

func TestFlagRequestRetriesCaptureAcrossDatasetReload(test *testing.T) {
	const pilotMaxArms = "pilot-max-arms"
	dataset := func(revision string, surcharge bool, arms int64) map[string]memprovider.InMemoryFlag {
		return map[string]memprovider.InMemoryFlag{
			"revision":                  {State: memprovider.Enabled, DefaultVariant: "current", Variants: map[string]any{"current": revision}},
			flags.EventSurcharge.Name(): {State: memprovider.Enabled, DefaultVariant: "current", Variants: map[string]any{"current": surcharge}},
			pilotMaxArms:                {State: memprovider.Enabled, DefaultVariant: "current", Variants: map[string]any{"current": arms}},
		}
	}
	provider := memprovider.NewInMemoryProvider(dataset("1", true, 3))
	client := reloadingFlagClient{
		IClient: rawFlagClient(test, provider),
		reload:  sync.OnceFunc(func() { provider.UpdateFlags(dataset("2", false, 4)) }),
	}
	runtime := New(platform.Dependencies{Flags: client})
	snapshot := runtime.captureFlags(test.Context(), "lisbon", []string{flags.EventSurcharge.Name(), pilotMaxArms}, func(name string) any {
		if name == pilotMaxArms {
			return int64(2)
		}
		return flags.Default(name)
	})
	if surcharge, arms := snapshot.On(flags.EventSurcharge), snapshot[pilotMaxArms]; surcharge || arms != int64(4) {
		test.Fatalf("request got surcharge %t and %v pilot arms, want false and 4 from revision 2", surcharge, arms)
	}
}

type reloadingFlagClient struct {
	openfeature.IClient
	reload func()
}

func (client reloadingFlagClient) Revision(ctx context.Context) (string, error) {
	return client.StringValue(ctx, "revision", "", openfeature.NewEvaluationContext("lisbon", nil))
}

func (client reloadingFlagClient) BooleanValueDetails(ctx context.Context, flag string, fallback bool, target openfeature.EvaluationContext, options ...openfeature.Option) (openfeature.BooleanEvaluationDetails, error) {
	value, err := client.IClient.BooleanValueDetails(ctx, flag, fallback, target, options...)
	client.reload()
	return value, err
}

func TestFlagProviderMustExposeDatasetRevision(test *testing.T) {
	client := rawFlagClient(test, memprovider.NewInMemoryProvider(nil))
	service, err := Build(platform.Dependencies{Flags: client, Clock: fake.NewClock(), Logger: &fake.Logger{}}, func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, Endpoint[struct{}, struct{}, struct{}]{
			Name: "show-tariff", Route: "GET /tariffs", Flags: []string{flags.EventSurcharge.Name()},
			Validate: func(struct{}) error { return nil }, Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
			Steps: func(context.Context, Env, struct{}, struct{}) (struct{}, error) { return struct{}{}, nil },
		})
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(test.Context()); err == nil || !strings.Contains(err.Error(), "must expose dataset revisions") {
		test.Fatalf("Start with unversioned flag client = %v", err)
	}
}

type revisionFlagClient struct{ openfeature.IClient }

func (*revisionFlagClient) Revision(context.Context) (string, error) { return "1", nil }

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

func flagClient(test *testing.T, provider *memprovider.InMemoryProvider) *revisionFlagClient {
	return &revisionFlagClient{IClient: rawFlagClient(test, provider)}
}

func rawFlagClient(test *testing.T, provider *memprovider.InMemoryProvider) *openfeature.Client {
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
