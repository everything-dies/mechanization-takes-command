package cloudevents

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

func TestCloudEventsBinaryAndStructuredDeliveries(test *testing.T) {
	protocol := Protocol{Tokens: fake.Tokens{"valid": {UserID: "parking-data"}}}
	const data = `{"zone":"centrum","expectedSec":42}`
	binary := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/push/zone-search-time", strings.NewReader(data))
	binary.Header.Set("Content-Type", "application/json")
	for header, value := range map[string]string{
		"Ce-Specversion": "1.0", "Ce-Source": "/parking", "Ce-Id": "123", "Ce-Type": "parking.forecast", "Ce-Tenant": "amsterdam", "Ce-Attempt": "2",
	} {
		binary.Header.Set(header, value)
	}
	structured := httptest.NewRequestWithContext(test.Context(), http.MethodPost, "/push/zone-search-time", strings.NewReader(
		`{"specversion":"1.0","id":"123","source":"/parking","type":"parking.forecast","tenant":"amsterdam","attempt":2,"data":`+data+`}`))
	structured.Header.Set("Content-Type", "application/cloudevents+json")
	var id string
	for _, request := range []*http.Request{structured, binary} {
		request.Header.Set("Authorization", "Bearer valid")
		envelope, err := protocol.Decode(test.Context(), request)
		if err != nil {
			test.Fatal(err)
		}
		message := envelope.Message
		if message.ID == "" || message.Tenant != "amsterdam" || message.Attempt != 2 || string(message.Body) != data {
			test.Fatalf("unexpected message: %+v", message)
		}
		if id != "" && message.ID != id {
			test.Fatal("delivery ID changed between encodings")
		}
		id = message.ID
	}
}
