package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	resendloyaltyrules "github.com/fernandocamargo/contracts-experiment/service-contracts/features/resend-loyalty-rules"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"golang.org/x/oauth2"
)

const (
	loyaltySink = "loyalty-rules"
	resendRoute = "/cities/lisbon/loyalty-rules/resends"
	loyaltyBody = `{ "freeMinutes": 60 }`
)

type resendConfig struct{}

func (resendConfig) FeatureEnabled(feature string) bool { return feature == "resend-loyalty-rules" }

type resendSinks map[string]platform.Sink

func (sinks resendSinks) Lookup(name string) (platform.Sink, bool) {
	sink, ok := sinks[name]
	return sink, ok
}

func TestResendIsScopedAndIdempotent(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test, `INSERT INTO public.outbox_messages
		(tenant, id, topic, body, body_bytes, trace_id, attempt, region) VALUES
		('lisbon', 'loyalty-event', 'loyalty.changed', '{"freeMinutes":60}', '{ "freeMinutes": 60 }', 'event-trace', 0, 'eu-central'),
		('porto', 'loyalty-event', 'loyalty.changed', '{"freeMinutes":30}', '{"freeMinutes":30}', 'porto-trace', 0, 'eu-central')`,
		`INSERT INTO public.outbox_deliveries (tenant, id, message_id, sink, job_id, state) VALUES
		('lisbon', 'a-original', 'loyalty-event', 'loyalty-rules', 901, 'sent'),
		('lisbon', 'z-other-sink', 'loyalty-event', 'tariff-changes', 902, 'sent'),
		('porto', 'z-other-city', 'loyalty-event', 'loyalty-rules', 903, 'sent')`)
	admin := storetest.Admin(test, pool)
	handler, received := startResend(test, ctx, postgres.New(pool),
		postgres.NewWorkerJobs(pool, river.Config{TestOnly: true, LeaderElectionDisabled: true}))

	test.Run("another sink in the same city", func(test *testing.T) {
		err := pgx.BeginFunc(test.Context(), admin, func(tx pgx.Tx) error {
			// A refused ID must be filtered out before the runtime tries to lock its event.
			if _, err := tx.Exec(ctx, `SELECT id FROM public.outbox_messages
				WHERE tenant = 'lisbon' AND id = 'loyalty-event' FOR UPDATE`); err != nil {
				return err
			}
			response := submitResend(ctx, handler, "wrong-sink-only", "z-other-sink")
			waitForResend(test, ctx, handler, response, "failed", "refused")
			var replays int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM public.outbox_deliveries WHERE replay_number > 0`).Scan(&replays); err != nil {
				return err
			}
			if replays != 0 {
				test.Fatalf("wrong sink committed %d replays, want zero", replays)
			}
			return nil
		})
		if err != nil {
			test.Fatal(err)
		}
	})

	for _, invalid := range []string{"z-other-city", "z-other-sink", "z-missing", "a-original"} {
		response := submitResend(ctx, handler, invalid, "a-original", invalid)
		waitForResend(test, ctx, handler, response, "failed", "refused")
	}

	accepted := submitResend(ctx, handler, "first", "a-original")
	waitForResend(test, ctx, handler, accepted, "succeeded", "")
	select {
	case receipt := <-received:
		if receipt != loyaltyBody {
			test.Fatalf("sink received %q, want %q", receipt, loyaltyBody)
		}
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}

	repeated := submitResend(ctx, handler, "first", "a-original")
	if repeated.Code != http.StatusAccepted || repeated.Header().Get("Location") != accepted.Header().Get("Location") ||
		repeated.Body.String() != accepted.Body.String() {
		test.Fatalf("duplicate response = %d %q %s", repeated.Code, repeated.Header().Get("Location"), repeated.Body)
	}
	var events, originals, replays, matchingReplay, audits, matchingAudit int
	err := admin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM public.outbox_messages WHERE topic = 'loyalty.changed'),
		(SELECT count(*) FROM public.outbox_deliveries WHERE replay_number = 0 AND state = 'sent' AND job_id BETWEEN 901 AND 903),
		(SELECT count(*) FROM public.outbox_deliveries WHERE replay_number > 0),
		(SELECT count(*) FROM public.outbox_deliveries AS delivery
		 JOIN public.outbox_messages AS event ON (event.tenant, event.id) = (delivery.tenant, delivery.message_id)
		 WHERE delivery.tenant = 'lisbon' AND delivery.sink = 'loyalty-rules'
		   AND delivery.replay_number = 1 AND delivery.id <> 'a-original' AND delivery.job_id > 0
		   AND event.id = 'loyalty-event' AND event.trace_id = 'event-trace' AND event.body_bytes = $1),
		(SELECT count(*) FROM public.outbox_messages WHERE topic = 'audit'),
		(SELECT count(*) FROM public.outbox_messages WHERE tenant = 'lisbon' AND topic = 'audit'
		   AND body @> '{"actor":"ana","action":"loyalty-rules.resent","subject":"a-original",
		                 "detail":{"reason":"recipient asked for a resend","replayNumber":1}}')`,
		[]byte(loyaltyBody)).Scan(&events, &originals, &replays, &matchingReplay, &audits, &matchingAudit)
	if err != nil || events != 2 || originals != 3 || replays != 1 || matchingReplay != 1 || audits != 1 || matchingAudit != 1 {
		test.Fatalf("events=%d originals=%d replays=%d matching=%d audits=%d matching=%d: %v",
			events, originals, replays, matchingReplay, audits, matchingAudit, err)
	}
}

func startResend(test *testing.T, ctx context.Context, store platform.Store, jobs *postgres.Jobs) (http.Handler, <-chan string) {
	test.Helper()
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil || request.Method != http.MethodPost || request.URL.Path != "/events" ||
			request.Header.Get("Idempotency-Key") != "loyalty-event:loyalty-rules" || request.Header.Get(platform.TraceHeader) != "event-trace" {
			test.Errorf("unexpected loyalty HTTP delivery: %v %s %s %v", err, request.Method, request.URL.Path, request.Header)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case received <- string(body):
			writer.WriteHeader(http.StatusNoContent)
		case <-request.Context().Done():
		}
	}))
	test.Cleanup(server.Close)
	credentials := platform.FixedCredentials(&oauth2.Token{AccessToken: "loyalty-token"})
	sink, err := app.NewLoyaltyRules(server.URL, credentials)
	if err != nil {
		test.Fatal(err)
	}
	instance, err := app.Build(platform.Dependencies{
		Deployment: platform.Deployment{Region: "eu-central", Intervals: map[string]time.Duration{
			"retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour,
		}},
		Config: resendConfig{},
		Store:  store, Jobs: jobs, Operations: postgres.Operations{}, Sinks: resendSinks{loyaltySink: sink}, Clock: fake.NewClock(),
		Logger: &fake.Logger{},
		Tokens: fake.Tokens{"member": {UserID: "ana", Grants: map[string][]string{"lisbon": {"write"}}}},
	}, resendloyaltyrules.Mount, func(_ *factory.Runtime, service *factory.Service, _ app.Services) error {
		service.OutboxWorkers[loyaltySink] = 1
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := instance.Start(ctx); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := instance.Stop(stop); err != nil {
			test.Error(err)
		}
	})
	return instance.HTTP, received
}

func submitResend(ctx context.Context, handler http.Handler, key string, ids ...string) *httptest.ResponseRecorder {
	body, _ := json.Marshal(resendloyaltyrules.Input{DeliveryIDs: ids, Reason: "recipient asked for a resend"})
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, resendRoute, bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer member")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func waitForResend(test *testing.T, ctx context.Context, handler http.Handler, response *httptest.ResponseRecorder, state, code string) {
	test.Helper()
	location := response.Header().Get("Location")
	if response.Code != http.StatusAccepted || location == "" {
		test.Fatalf("resend submission = %d %s", response.Code, response.Body)
	}
	ticks := time.NewTicker(10 * time.Millisecond)
	defer ticks.Stop()
	for {
		response := trackedRequest(ctx, handler, http.MethodGet, location, "")
		var status platform.Status
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &status) != nil {
			test.Fatalf("resend status = %d %s", response.Code, response.Body)
		}
		if status.State == "failed" || status.State == "succeeded" {
			var gotCode string
			if status.Error != nil {
				gotCode = status.Error.Code
			}
			if status.State != state || gotCode != code {
				test.Fatalf("resend status = %s, want %s %q", response.Body, state, code)
			}
			return
		}
		select {
		case <-ctx.Done():
			test.Fatal(ctx.Err())
		case <-ticks.C:
		}
	}
}
