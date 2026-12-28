package checkdrivergroups

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestObserveRejectsAnotherGroup(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"id":"other","revision":"r2","name":"Other"}`))
	}))
	defer server.Close()
	handle, err := app.NewDriverSchema(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	if _, err := Observe(test.Context(), app.Services{DriverSchema: handle}, tables.DriverGroup{ID: "wanted"}, factory.Tick{}); err == nil {
		test.Fatal("Observe accepted a different group id")
	}
}
