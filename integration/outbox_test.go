package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	fanoutTopic = "tariff.approved"
	fanoutTrace = "approve-day-rate"
	fanoutBody  = `{"tariff":"day-rate","hourly":120}`
)

func TestOutboxFanoutIsAtomic(test *testing.T) {
	for _, scenario := range []struct {
		name        string
		failSecond  bool
		rejectRow   bool
		rollback    bool
		status      int
		afterCommit [4]int
	}{
		{name: "ignored second insert error", failSecond: true, status: http.StatusInternalServerError},
		{name: "database rejects second delivery", rejectRow: true, status: http.StatusUnprocessableEntity},
		{name: "business rollback", rollback: true, status: http.StatusConflict},
		{name: "commit", status: http.StatusOK, afterCommit: [4]int{1, 1, 2, 2}},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
			defer cancel()
			var setup []string
			if scenario.rejectRow {
				setup = append(setup, `ALTER TABLE public.outbox_deliveries ADD CHECK (sink <> 'zone-rebalance')`)
			}
			pool := storetest.New(test, setup...)
			var store platform.Store = postgres.New(pool)
			if scenario.failSecond {
				store = failSecondDeliveryStore{store}
			}
			deps := platform.Dependencies{
				Deployment: platform.Deployment{Region: "eu-central"}, Store: store, Logger: &fake.Logger{},
				Tokens: fake.Tokens{"member": {UserID: "ana", Tenant: "lisbon"}},
			}
			service, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
				service.FeatureEvents["approve-day-rate"] = []string{fanoutTopic}
				service.OutboxRoutes[fanoutTopic] = []string{"tariff-changes", "zone-rebalance"}
				service.OutboxAttempts["tariff-changes"], service.OutboxAttempts["zone-rebalance"] = 3, 5
				return factory.Serve(runtime, service, factory.Endpoint[struct{}, struct{}, string]{
					Name: "approve-day-rate", Route: "POST /tariff-approvals",
					Validate:  func(struct{}) error { return nil },
					Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
					Steps: func(ctx context.Context, env factory.Env, _, _ struct{}) (string, error) {
						if _, err := env.Tx.Put("tariff_approvals", "day-rate", 120, platform.Absent); err != nil {
							return "", err
						}
						publishError := env.Publish(fanoutTopic, struct {
							Tariff string `json:"tariff"`
							Hourly int    `json:"hourly"`
						}{"day-rate", 120})
						if scenario.failSecond {
							if !errors.Is(publishError, errSecondDelivery) {
								test.Errorf("Publish returned %v, want the second insert error", publishError)
							}
						} else if publishError != nil {
							return "", publishError
						}
						checkFanoutCounts(test, ctx, pool, [4]int{})
						if scenario.rollback {
							return "", factory.Conflict("tariff approval rolled back")
						}
						return "approved", nil
					},
				})
			})
			if err != nil {
				test.Fatal(err)
			}
			if err := service.Start(ctx); err != nil {
				test.Fatal(err)
			}
			defer func() {
				if err := service.Stop(ctx); err != nil {
					test.Error(err)
				}
			}()
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/tariff-approvals", nil)
			request.Header.Set("Authorization", "Bearer member")
			request.Header.Set(platform.TraceHeader, fanoutTrace)
			response := httptest.NewRecorder()
			service.HTTP.ServeHTTP(response, request)
			if response.Code != scenario.status {
				test.Fatalf("approval returned %d, want %d: %s", response.Code, scenario.status, response.Body)
			}
			checkFanoutCounts(test, ctx, pool, scenario.afterCommit)
			if scenario.status == http.StatusOK {
				checkFanoutRecords(test, ctx, pool)
			}
		})
	}
}

func checkFanoutCounts(test *testing.T, ctx context.Context, pool *pgxpool.Pool, want [4]int) {
	test.Helper()
	var got [4]int
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM public.documents WHERE name = 'tariff_approvals'),
			(SELECT count(*) FROM public.outbox_messages),
			(SELECT count(*) FROM public.outbox_deliveries),
			(SELECT count(*) FROM public.river_job)`).Scan(&got[0], &got[1], &got[2], &got[3])
	})
	if err != nil || got != want {
		test.Errorf("visible business rows, events, deliveries and jobs = %v, want %v (error %v)", got, want, err)
	}
}

func checkFanoutRecords(test *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	test.Helper()
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant', 'lisbon', true)"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT delivery.sink
			FROM public.outbox_messages AS event
			JOIN public.outbox_deliveries AS delivery ON (delivery.tenant, delivery.message_id) = (event.tenant, event.id)
			JOIN public.river_job AS job ON job.id = delivery.job_id
			WHERE event.tenant = 'lisbon' AND event.id <> '' AND event.region = 'eu-central'
			  AND event.topic = $1 AND event.trace_id = $2 AND event.body_bytes = $3
			  AND delivery.id <> '' AND delivery.replay_number = 0 AND delivery.state = 'pending'
			  AND job.kind = 'outbox_delivery' AND job.queue = delivery.sink AND job.state = 'available'
			  AND job.args = jsonb_build_object('deliveryId', delivery.id)
			  AND job.max_attempts = CASE delivery.sink WHEN 'tariff-changes' THEN 3 WHEN 'zone-rebalance' THEN 5 END
			ORDER BY delivery.sink`, fanoutTopic, fanoutTrace, []byte(fanoutBody))
		if err != nil {
			return err
		}
		sinks, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if !slices.Equal(sinks, []string{"tariff-changes", "zone-rebalance"}) {
			return fmt.Errorf("deliveries with matching event and job data: %v", sinks)
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
}

var errSecondDelivery = errors.New("second delivery insert failed")

type failSecondDeliveryStore struct{ platform.Store }

func (store failSecondDeliveryStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		return work(&failSecondDeliveryTx{Tx: tx, outbox: tx.(platform.OutboxTx)})
	})
}

type failSecondDeliveryTx struct {
	platform.Tx
	outbox platform.OutboxTx
	staged int
}

func (tx *failSecondDeliveryTx) InsertDelivery(ctx context.Context, delivery platform.Delivery, attempts int) error {
	if tx.staged == 1 && delivery.Sink == "zone-rebalance" {
		return errSecondDelivery
	}
	if err := tx.outbox.InsertDelivery(ctx, delivery, attempts); err != nil {
		return err
	}
	tx.staged++
	return nil
}

func TestPublishUsesOriginatingFeatureDeclaration(test *testing.T) {
	for _, scenario := range []struct {
		name, topic string
		closed      bool
		rejected    bool
		ignore      bool
	}{
		{name: "unknown topic", topic: "tariff.approved-typo", closed: true, rejected: true},
		{name: "ignored unknown topic", topic: "tariff.approved-typo", closed: true, rejected: true, ignore: true},
		{name: "foreign topic", topic: fanoutTopic, closed: true, rejected: true, ignore: true},
		{name: "foreign topic without a declaration", topic: fanoutTopic, rejected: true},
		{name: "declared internal topic", topic: "tariff.proposal-reviewed", closed: true},
		{name: "internal topic without a declaration", topic: "tariff.proposal-reviewed", rejected: true},
		{name: "ignored internal topic without a declaration", topic: "tariff.proposal-reviewed", rejected: true, ignore: true},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			ctx := test.Context()
			pool := storetest.New(test)
			deps := platform.Dependencies{
				Deployment: platform.Deployment{Region: "eu-central"}, Store: postgres.New(pool), Logger: &fake.Logger{},
				Clock: fake.NewClock(), Tokens: fake.Tokens{"member": {UserID: "ana", Tenant: "lisbon"}},
			}
			instance, err := factory.Build(deps, func(runtime *factory.Runtime, service *factory.Service) error {
				service.FeatureEvents["approve-day-rate"] = []string{fanoutTopic}
				service.OutboxRoutes[fanoutTopic] = []string{"tariff-changes"}
				service.OutboxAttempts["tariff-changes"] = 3
				if scenario.closed {
					service.FeatureEvents["review-day-rate"] = []string{"tariff.proposal-reviewed"}
					service.OutboxRoutes["tariff.proposal-reviewed"] = nil
				}
				return factory.Serve(runtime, service, factory.Endpoint[struct{}, struct{}, string]{
					Name: "review-day-rate", Route: "POST /tariff-approvals",
					Validate:  func(struct{}) error { return nil },
					Authorize: func(platform.Identity, struct{}, struct{}) error { return nil },
					Steps: func(_ context.Context, env factory.Env, _, _ struct{}) (string, error) {
						if _, err := env.Tx.Put("tariff_approvals", "day-rate", 120, platform.Absent); err != nil {
							return "", err
						}
						if scenario.closed {
							if err := env.Publish("tariff.proposal-reviewed", "day-rate"); err != nil {
								return "", err
							}
						}
						if !scenario.rejected {
							return "reviewed", nil
						}
						err := env.Publish(scenario.topic, "day-rate")
						if !errors.Is(err, platform.ErrRejected) {
							test.Errorf("Publish(%q) = %v, want rejection", scenario.topic, err)
						}
						if scenario.ignore {
							return "reviewed", nil
						}
						return "", err
					},
				})
			})
			if err != nil {
				test.Fatal(err)
			}
			if err := instance.Start(ctx); err != nil {
				test.Fatal(err)
			}
			defer func() {
				if err := instance.Stop(ctx); err != nil {
					test.Error(err)
				}
			}()
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/tariff-approvals", nil)
			request.Header.Set("Authorization", "Bearer member")
			response := httptest.NewRecorder()
			instance.HTTP.ServeHTTP(response, request)
			status, counts := http.StatusOK, [4]int{1, 1, 0, 0}
			if scenario.rejected {
				status, counts = http.StatusUnprocessableEntity, [4]int{}
			}
			if response.Code != status {
				test.Errorf("review returned %d, want %d: %s", response.Code, status, response.Body)
			}
			checkFanoutCounts(test, ctx, pool, counts)
		})
	}
}
