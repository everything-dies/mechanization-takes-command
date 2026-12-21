package createtariff

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
)

func TestMain(tests *testing.M) { storetest.Run(tests) }

func TestEventSurchargeRequiresTheCityFlag(test *testing.T) {
	ctx := test.Context()
	api := isolated.NewAPI()
	provider := memprovider.NewInMemoryProvider(surcharge(false))
	if err := api.SetProviderAndWait(ctx, provider); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := api.Shutdown(context.WithoutCancel(ctx)); err != nil {
			test.Error(err)
		}
	})
	database := postgres.New(storetest.New(test))
	service, err := NewService(platform.Dependencies{
		Clock: fake.NewClock(), Logger: &fake.Logger{}, Store: database, Flags: tariffFlagClient{api.NewClient()},
		Tokens: fake.Tokens{"clerk": {Tenant: "porto", Grants: map[string][]string{"lisbon": {"write"}}}},
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := service.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := service.Stop(context.WithoutCancel(ctx)); err != nil {
			test.Error(err)
		}
	})
	create := func(body string) *httptest.ResponseRecorder {
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/cities/lisbon/tariffs", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer clerk")
		response := httptest.NewRecorder()
		service.HTTP.ServeHTTP(response, request)
		return response
	}
	response := create(`{"eventSurcharge":200}`)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "name") {
		test.Fatalf("Validate should reject the missing name before Restrict: %d %s", response.Code, response.Body)
	}
	const request = `{"name":"Market","eventSurcharge":200}`
	response = create(request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "eventSurcharge") {
		test.Fatalf("flag off = %d %s", response.Code, response.Body)
	}
	provider.UpdateFlags(surcharge(true))
	response = create(request)
	if response.Code != http.StatusCreated {
		test.Fatalf("flag on = %d %s", response.Code, response.Body)
	}
	var output Output
	if err := json.Unmarshal(response.Body.Bytes(), &output); err != nil {
		test.Fatal(err)
	}
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(tx platform.Tx) error {
		tariff, err := tables.Tariffs.Get(ctx, tx, output.ID)
		if tariff.EventSurcharge != 200 {
			test.Errorf("stored event surcharge = %d", tariff.EventSurcharge)
		}
		return err
	}); err != nil {
		test.Fatal(err)
	}
}

type tariffFlagClient struct{ openfeature.IClient }

func (tariffFlagClient) Revision(context.Context) (string, error) { return "test", nil }

func surcharge(enabled bool) map[string]memprovider.InMemoryFlag {
	return map[string]memprovider.InMemoryFlag{
		"event-surcharge": {State: memprovider.Enabled, DefaultVariant: "current", Variants: map[string]any{"current": enabled}},
	}
}
