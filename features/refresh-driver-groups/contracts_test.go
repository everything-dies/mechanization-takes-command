package refreshdrivergroups

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
)

func TestFetchUsesDriverSchemaHTTPPage(test *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/groups" {
			http.NotFound(writer, request)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"items":[{"id":"resident","revision":"r2","name":"Residents"}],"next":"done"}`))
	}))
	defer server.Close()
	handle, err := app.NewDriverSchema(server.URL)
	if err != nil {
		test.Fatal(err)
	}
	page, err := Fetch(test.Context(), app.Services{DriverSchema: handle}, factory.Tick{}, factory.PageRequest{Limit: 10})
	if err != nil {
		test.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != "resident" || page.Next != "done" {
		test.Fatalf("page = %+v", page)
	}
}
