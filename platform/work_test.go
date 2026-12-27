package platform_test

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestStatusEnvelope(test *testing.T) {
	accepted := time.Date(2026, 12, 15, 8, 30, 0, 0, time.UTC)
	started := accepted.Add(2 * time.Second)
	finished := started.Add(39 * time.Second)
	response := httptest.NewRecorder()
	platform.WriteStatus(response, platform.Status{
		ID: "op-83c9", State: "failed", AcceptedAt: accepted, StartedAt: &started, FinishedAt: &finished,
		Error: &platform.StatusError{Code: "revision_unavailable"},
	})
	var body map[string]json.RawMessage
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		test.Fatal(err)
	}
	for _, key := range []string{"id", "state", "acceptedAt", "startedAt", "finishedAt", "error"} {
		if _, ok := body[key]; !ok {
			test.Errorf("status omitted %q: %s", key, response.Body)
		}
	}
	var failure platform.StatusError
	if err := json.Unmarshal(body["error"], &failure); err != nil || failure.Code != "revision_unavailable" {
		test.Errorf("error = %s, decode error = %v", body["error"], err)
	}
	if strings.Contains(response.Body.String(), "input") || strings.Contains(response.Body.String(), "credential") {
		test.Errorf("status exposed private data: %s", response.Body)
	}
	if response.Code != 200 || response.Header().Get("Content-Type") != "application/json" {
		test.Errorf("status response = %d %q", response.Code, response.Header().Get("Content-Type"))
	}
}

func TestStatusTimesAreUTC(test *testing.T) {
	lisbon := time.Date(2026, 7, 15, 9, 30, 0, 0, time.FixedZone("Lisbon", 3600))
	response := httptest.NewRecorder()
	platform.WriteStatus(response, platform.Status{ID: "op-83c9", State: "completed", AcceptedAt: lisbon, StartedAt: &lisbon, FinishedAt: &lisbon, ExpiresAt: &lisbon})
	var body map[string]string
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		test.Fatal(err)
	}
	for _, key := range []string{"acceptedAt", "startedAt", "finishedAt", "expiresAt"} {
		if body[key] != "2026-07-15T08:30:00Z" {
			test.Errorf("%s = %q, want 2026-07-15T08:30:00Z", key, body[key])
		}
	}
	if _, offset := lisbon.Zone(); offset != 3600 {
		test.Errorf("the caller's time has the offset %d, want 3600", offset)
	}
}
