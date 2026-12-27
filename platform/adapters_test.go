package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPartnerDirectorySendsWebhooks(test *testing.T) {
	var status, requests int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		body, err := io.ReadAll(request.Body)
		if err != nil || string(body) != `{"tariff":"day-rate"}` || request.Header.Get("Webhook-Id") != "day-rate-event" {
			test.Errorf("webhook body = %q, id = %q, error = %v", body, request.Header.Get("Webhook-Id"), err)
		}
		if status == http.StatusTemporaryRedirect {
			writer.Header().Set("Location", "/other")
		}
		writer.WriteHeader(status)
	}))
	test.Cleanup(server.Close)
	directory, err := ParsePartners(fmt.Sprintf(`{
		"garage": {"tenant": "lisbon", "active": true, "webhookURL": %[1]q},
		"closed": {"tenant": "lisbon", "active": false, "webhookURL": %[1]q},
		"silent": {"tenant": "lisbon", "active": true}
	}`, server.URL))
	if err != nil {
		test.Fatal(err)
	}
	webhook := Webhook{Body: []byte(`{"tariff":"day-rate"}`), Headers: map[string]string{"Webhook-Id": "day-rate-event"}}
	for _, entry := range []struct {
		partner  string
		status   int
		want     error
		requests int
	}{
		{"garage", http.StatusNoContent, nil, 1},
		{"garage", http.StatusTooManyRequests, ErrUnavailable, 1},
		{"garage", http.StatusServiceUnavailable, ErrUnavailable, 1},
		{"garage", http.StatusBadRequest, ErrRejected, 1},
		{"garage", http.StatusTemporaryRedirect, ErrRejected, 1},
		{"closed", http.StatusNoContent, ErrNotFound, 0},
		{"silent", http.StatusNoContent, ErrNotFound, 0},
		{"unknown", http.StatusNoContent, ErrNotFound, 0},
	} {
		status, requests = entry.status, 0
		if err := directory.Send(test.Context(), entry.partner, webhook); !errors.Is(err, entry.want) {
			test.Errorf("webhook to %s with status %d gave %v, want %v", entry.partner, entry.status, err, entry.want)
		}
		if requests != entry.requests {
			test.Errorf("webhook to %s with status %d made %d requests, want %d", entry.partner, entry.status, requests, entry.requests)
		}
	}
	server.Close()
	if err := directory.Send(test.Context(), "garage", webhook); !errors.Is(err, ErrUnavailable) {
		test.Errorf("webhook to a stopped server gave %v, want unavailable", err)
	}
}

func TestParsePartnersRefusesUnsafeEntries(test *testing.T) {
	for _, raw := range []string{
		`null`, `[]`, `{"": {"active": true}}`, `{"garage": {"id": "other"}}`,
		`{"garage": {"webhookURL": "file:///etc/hosts"}}`, `{"garage": {"webhookURL": "https://user:password@garage.example"}}`,
	} {
		if directory, err := ParsePartners(raw); err == nil {
			test.Errorf("ParsePartners(%s) = %+v, want an error", raw, directory.entries)
		}
	}
}

func TestSlogLoggerKeepsTheTrace(test *testing.T) {
	var output bytes.Buffer
	logger := SlogLogger{Logger: slog.New(slog.NewJSONHandler(&output, nil))}
	logger.Log(WithTrace(test.Context(), "trace-day-rate"), "tariff.changed", map[string]any{"tariff": "day-rate"})
	var line map[string]any
	if err := json.Unmarshal(output.Bytes(), &line); err != nil {
		test.Fatal(err)
	}
	if line["msg"] != "tariff.changed" || line["traceId"] != "trace-day-rate" || line["tariff"] != "day-rate" {
		test.Errorf("log line = %v, want the event, its trace and its tariff", line)
	}
}

func TestWallClockSleepStopsWithTheContext(test *testing.T) {
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	if err := (WallClock{}).Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		test.Errorf("sleep with a canceled context gave %v, want canceled", err)
	}
	if err := (WallClock{}).Sleep(test.Context(), 0); err != nil {
		test.Errorf("a finished sleep gave %v, want no error", err)
	}
}
