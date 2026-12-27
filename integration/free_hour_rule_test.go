package integration

import (
	"context"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/service"
	"github.com/jackc/pgx/v5"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/riverqueue/river"
)

type freeHourRelayLog map[string]chan struct{}

type freeHourFlagClient struct{ openfeature.IClient }

func (freeHourFlagClient) Revision(context.Context) (string, error) { return "test", nil }

func (logger freeHourRelayLog) Log(ctx context.Context, event string, fields map[string]any) {
	if event != "outbox.delivery" || fields["outcome"] != "sent" {
		return
	}
	sink, _ := fields["sink"].(string)
	if sent := logger[sink]; sent != nil {
		select {
		case sent <- struct{}{}:
		case <-ctx.Done():
		}
	}
}

func TestFreeHourRulePublication(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), 25*time.Second)
	defer cancel()
	pool := storetest.New(test, `INSERT INTO public.free_hour_rules (tenant, id, minutes) VALUES ('lisbon', 'central', 30)`)
	admin := storetest.Admin(test, pool)
	var loyaltySends, tariffSends atomic.Int32
	recoverLoyalty := make(chan struct{})
	loyaltyRetry := make(chan struct{})
	sent := freeHourRelayLog{loyaltySink: make(chan struct{}, 1), relaySinkName: make(chan struct{}, 1)}
	discard := relaySink(func(context.Context, platform.Outbound, platform.Delivery) error { return nil })
	deps := check.Dependencies(pool)
	deps.Files, _ = callbackResults(test)
	deps.Clock = fake.NewControlledClock()
	deps.Deployment = platform.Deployment{Region: "eu-central", Intervals: map[string]time.Duration{
		"retainSent": 24 * time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour,
		"pilot-sample-size.sweep": time.Hour, "pilot-sample-size.poll": time.Hour,
		"optimize-zone-rates.sweep":   time.Hour,
		"rebalance-zone-prices.sweep": time.Hour,
	}}
	deps.Tenants = postgres.NewTenants(pool, deps.Deployment)
	deps.Schedules = postgres.NewScheduleStore(pool)
	deps.Queue = &fake.Queue{Topics: map[string]bool{"promotion.events": true, "pilot.promotion-history": true, "zone-rebalance.completed": true}}
	api := isolated.NewAPI()
	if err := api.SetProviderAndWait(ctx, memprovider.NewInMemoryProvider(nil)); err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() {
		if err := api.Shutdown(context.WithoutCancel(ctx)); err != nil {
			test.Error(err)
		}
	})
	deps.Flags = freeHourFlagClient{api.NewClient()}
	deps.Partners = fake.Partners{}
	deps.Logger = sent
	deps.Jobs = postgres.NewWorkerJobs(pool, river.Config{TestOnly: true})
	deps.Operations = postgres.Operations{}
	deps.Flows = postgres.Flows{}
	deps.Deliveries = postgres.New(pool)
	deps.Sinks = resendSinks{
		"audit": discard, "zone-rebalance": discard,
		loyaltySink: relaySink(func(attemptCtx context.Context, _ platform.Outbound, _ platform.Delivery) error {
			switch loyaltySends.Add(1) {
			case 1:
				return platform.ErrUnavailable
			case 2:
				close(loyaltyRetry)
			}
			// Keep the retry in flight until the test observes the other delivery.
			select {
			case <-recoverLoyalty:
				return nil
			case <-attemptCtx.Done():
				return attemptCtx.Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
		relaySinkName: relaySink(func(context.Context, platform.Outbound, platform.Delivery) error {
			tariffSends.Add(1)
			return nil
		}),
	}
	instance := check.Start(test, deps, service.NewService)
	const path = "/cities/lisbon/free-hour-rules/central"
	const body = `{"minutes":45}`
	stale := check.Request(ctx, instance, http.MethodPut, path, "officer", body, [2]string{"If-Match", `"8"`})
	if stale.Code != http.StatusPreconditionFailed {
		test.Fatalf("stale write = %d: %s", stale.Code, stale.Body)
	}
	var events int
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM public.outbox_messages").Scan(&events); err != nil || events != 0 {
		test.Fatalf("stale write committed %d outbox messages: %v", events, err)
	}

	saved := check.Request(ctx, instance, http.MethodPut, path, "officer", body, [2]string{"If-Match", `"1"`})
	if saved.Code != http.StatusOK || saved.Header().Get("ETag") != `"2"` {
		test.Fatalf("write = %d, ETag = %q: %s", saved.Code, saved.Header().Get("ETag"), saved.Body)
	}
	var eventID string
	if err := admin.QueryRow(ctx, `SELECT count(*), coalesce(min(id) FILTER (
		WHERE tenant = 'lisbon' AND body = '{"id":"central","minutes":45}'), '')
		FROM public.outbox_messages WHERE topic = 'free-hour-rule.changed'`).Scan(&events, &eventID); err != nil || events != 1 || eventID == "" {
		test.Fatalf("write committed %d rule events, matching event ID %q: %v", events, eventID, err)
	}
	var audits int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM public.outbox_messages
		WHERE topic = 'audit' AND tenant = 'lisbon' AND body @> '{
			"actor":"ana", "action":"free-hour-rule.changed", "subject":"free_hour_rules/central",
			"before":{"minutes":30}, "after":{"minutes":45}
		}'`).Scan(&audits); err != nil || audits != 1 {
		test.Fatalf("matching audit records = %d: %v", audits, err)
	}

	waitForFreeHourSend(test, ctx, loyaltyRetry, "loyalty retry")
	waitForFreeHourSend(test, ctx, sent[relaySinkName], "tariff delivery")
	close(recoverLoyalty)
	waitForFreeHourSend(test, ctx, sent[loyaltySink], "loyalty delivery")
	if loyalty, tariff := loyaltySends.Load(), tariffSends.Load(); loyalty != 2 || tariff != 1 {
		test.Fatalf("sends after retry: loyalty=%d tariff=%d, want 2 and 1", loyalty, tariff)
	}

	type delivery struct {
		Sink, State, Job string
		Attempt          int
	}
	rows, err := admin.Query(ctx, `SELECT delivery.sink, delivery.state, job.state::text, job.attempt
		FROM public.outbox_deliveries AS delivery
		LEFT JOIN public.river_job AS job ON job.id = delivery.job_id
		WHERE delivery.tenant = 'lisbon' AND delivery.message_id = $1
		ORDER BY delivery.sink`, eventID)
	if err != nil {
		test.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[delivery])
	want := []delivery{{loyaltySink, "sent", "completed", 2}, {relaySinkName, "sent", "completed", 1}}
	if err != nil || !slices.Equal(got, want) {
		test.Fatalf("delivery rows = %+v, want %+v: %v", got, want, err)
	}
}

func waitForFreeHourSend(test *testing.T, ctx context.Context, sent <-chan struct{}, label string) {
	test.Helper()
	select {
	case <-sent:
	case <-ctx.Done():
		test.Fatalf("wait for %s: %v", label, ctx.Err())
	}
}
