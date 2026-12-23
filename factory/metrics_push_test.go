package factory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type zoneSnapshot struct {
	Zone string    `json:"zone"`
	At   time.Time `json:"at"`
}

func fakePushRequest(test *testing.T, service Service, method, route, body string, handshake bool) {
	test.Helper()
	request := httptest.NewRequestWithContext(test.Context(), method, route, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer test-token")
	if handshake {
		request.Header.Set("X-Push-Handshake", "confirm")
	}
	response := httptest.NewRecorder()
	service.HTTP.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		test.Fatalf("%s %s returned %d, want %d", method, route, response.Code, http.StatusOK)
	}
}

func TestPushHandshakeSkipAndDuplicateHaveTheirOwnMetrics(test *testing.T) {
	const (
		handshakeFeature = "zone-handshake"
		stampFeature     = "zone-snapshots"
		identifyFeature  = "zone-alerts"
		handshakeRoute   = "/push/zone-handshake"
		stampRoute       = "/push/zone-snapshots"
		identifyRoute    = "/push/zone-alerts"
	)
	pool := storetest.New(test)
	deps := platform.Dependencies{
		Store: postgres.New(pool), Queue: &fake.Queue{}, Logger: &fake.Logger{},
		Jobs:          postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}),
		PushProtocols: map[string]platform.PushProtocol{"fake": fake.PushProtocol{Token: "test-token"}},
	}
	reader := metricReader(test, &deps)
	ingress := func(route string) PushIngress { return PushIngress{Route: "POST " + route, Protocol: "fake"} }
	service, err := Build(deps, func(runtime *Runtime, service *Service) error {
		identify := func(event zoneSnapshot) string { return event.Zone }
		handle := func(context.Context, Env, zoneSnapshot) error { return nil }
		for _, subscriber := range []Subscriber[zoneSnapshot]{
			{Name: handshakeFeature, Topic: "parking.handshakes", Attempts: forecastAttempts, Push: ingress(handshakeRoute), Identify: identify, Handle: handle},
			{Name: stampFeature, Topic: "parking.snapshots", Attempts: forecastAttempts, Push: ingress(stampRoute), Handle: handle,
				Stamp: func(event zoneSnapshot) (string, time.Time) { return event.Zone, event.At }},
			{Name: identifyFeature, Topic: "parking.alerts", Attempts: forecastAttempts, Push: ingress(identifyRoute), Identify: identify, Handle: handle},
		} {
			if err := Subscribe(runtime, service, subscriber); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)

	message := func(id string, at time.Time) string {
		return `{"id":"` + id + `","tenant":"berlin","attempt":1,"body":{"zone":"zentrum","at":"` + at.Format(time.RFC3339) + `"}}`
	}
	older := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	newer := older.Add(time.Minute)
	// A handshake from the sender, on the POST route and on OPTIONS.
	fakePushRequest(test, service, http.MethodPost, handshakeRoute, "", true)
	fakePushRequest(test, service, http.MethodOptions, handshakeRoute, "", false)
	// The newer snapshot is handled, and the older one that arrives after it is skipped.
	fakePushRequest(test, service, http.MethodPost, stampRoute, message("snapshot-2", newer), false)
	fakePushRequest(test, service, http.MethodPost, stampRoute, message("snapshot-1", older), false)
	// The same alert twice is handled once and then repeated.
	for range 2 {
		fakePushRequest(test, service, http.MethodPost, identifyRoute, message("alert-1", newer), false)
	}

	instruments := collectMetrics(test, reader)
	expected := map[string]map[attribute.Distinct]int64{
		"unit_runs_total": {
			metricSeries("feature", handshakeFeature, "kind", "handshake", "outcome", "2xx"):    2,
			metricSeries("feature", stampFeature, "kind", "message", "outcome", "handled"):      1,
			metricSeries("feature", stampFeature, "kind", "message", "outcome", "skipped"):      1,
			metricSeries("feature", identifyFeature, "kind", "message", "outcome", "handled"):   1,
			metricSeries("feature", identifyFeature, "kind", "message", "outcome", "duplicate"): 1,
			// Each delivery is also one request. A handshake is not: it has no request series.
			metricSeries("feature", stampFeature, "kind", "request", "outcome", "2xx"):    2,
			metricSeries("feature", identifyFeature, "kind", "request", "outcome", "2xx"): 2,
		},
		"unit_duration_seconds": {
			metricSeries("feature", handshakeFeature, "kind", "handshake"): 2,
			metricSeries("feature", stampFeature, "kind", "message"):       2,
			metricSeries("feature", identifyFeature, "kind", "message"):    2,
			metricSeries("feature", stampFeature, "kind", "request"):       2,
			metricSeries("feature", identifyFeature, "kind", "request"):    2,
		},
	}
	for name, counts := range expected {
		test.Run(name, func(test *testing.T) { assertMetricCounts(test, instruments[name], counts) })
	}
	test.Run("attributes", func(test *testing.T) {
		for name, instrument := range instruments {
			switch data := instrument.(type) {
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					assertMetricAttributes(test, name, point.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, point := range data.DataPoints {
					assertMetricAttributes(test, name, point.Attributes)
				}
			default:
				test.Fatalf("instrument %s has unexpected aggregation %T", name, instrument)
			}
		}
	})
}
