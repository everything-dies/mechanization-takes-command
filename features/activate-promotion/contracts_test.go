package activatepromotion_test

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	activatepromotion "github.com/fernandocamargo/contracts-experiment/service-contracts/features/activate-promotion"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	importfacilities "github.com/fernandocamargo/contracts-experiment/service-contracts/features/import-facilities"
	pilothistory "github.com/fernandocamargo/contracts-experiment/service-contracts/features/pilot-history"
	promotionevents "github.com/fernandocamargo/contracts-experiment/service-contracts/features/promotion-events"
	showpilothistory "github.com/fernandocamargo/contracts-experiment/service-contracts/features/show-pilot-history"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestMain(tests *testing.M) { storetest.Run(tests) }

const (
	activationPath = "/price-pilots/off-peak/promotions"
	historyPath    = "/price-pilots/off-peak/history"
	historyTopic   = "pilot.promotion-history"
	activation     = `{"sequence":1,"spaces":2,"contributionPerSpace":1999,"garageConsented":true}`
)

func TestAPromotionActivatesOnceAndReachesPilotHistory(test *testing.T) {
	pool := storetest.New(test)
	deps := check.ConsumerDependencies(pool)
	deps.Queue = &fake.Queue{Topics: map[string]bool{historyTopic: true}}
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return app.Build(deps, activatepromotion.Mount, pilothistory.Mount, showpilothistory.Mount)
	})
	ctx := test.Context()
	key := [2]string{"Idempotency-Key", "activation"}
	first := check.Request(ctx, service, http.MethodPost, activationPath, "officer", activation, key, [2]string{platform.TraceHeader, "trace-9"})
	replay := check.Request(ctx, service, http.MethodPost, activationPath, "officer", activation, key)
	if first.Code != http.StatusCreated || replay.Code != first.Code || replay.Body.String() != first.Body.String() {
		test.Fatalf("first: %d %s; replay: %d %s", first.Code, first.Body, replay.Code, replay.Body)
	}
	promotion := check.Decode[activatepromotion.Output](test, first)
	if promotion.Contribution != 3998 {
		test.Fatalf("city contribution: %d", promotion.Contribution)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var stored parking.Promotion
		version, err := tx.Get("promotions", promotion.ID, &stored)
		if version != 1 || stored != promotion || promotionCount(test, tx) != 1 {
			test.Errorf("stored promotion %+v at version %d", stored, version)
		}
		return err
	})
	events := check.Outbox(test, pool, historyTopic)
	if len(events) != 1 || events[0].TraceID != "trace-9" || events[0].Tenant != "lisbon" {
		test.Fatalf("activation outbox: %+v", events)
	}
	if err := check.Deliver(ctx, service, events[0]); err != nil {
		test.Fatal(err)
	}
	response := check.Request(ctx, service, http.MethodGet, historyPath, "officer", "")
	history := check.Decode[showpilothistory.Output](test, response)
	if len(history.Promotions) != 1 || history.Promotions[0].ID != promotion.ID {
		test.Fatalf("history: %d %s", response.Code, response.Body)
	}
}

func TestDeclinedPromotionCompensatesFundingAndCapacity(test *testing.T) {
	pool := storetest.New(test)
	deps := check.Dependencies(pool)
	log := &fake.Logger{}
	deps.Logger = log
	service := check.Start(test, deps, activatepromotion.NewService)
	ctx := test.Context()
	const declined = `{"sequence":1,"spaces":2,"contributionPerSpace":1999,"garageConsented":false}`
	response := check.Request(ctx, service, http.MethodPost, activationPath, "officer", declined, [2]string{"Idempotency-Key", "declined"})
	if response.Code != http.StatusUnprocessableEntity {
		test.Fatalf("declined promotion: %d %s", response.Code, response.Body)
	}
	var compensations []string
	for _, line := range log.Lines {
		switch line.Event {
		case "promotion.funding-released":
			compensations = append(compensations, line.Event)
			if line.Fields["pilot"] != "off-peak" || line.Fields["contribution"] != int64(3998) {
				test.Errorf("funding compensation: %+v", line.Fields)
			}
		case "promotion.capacity-released":
			compensations = append(compensations, line.Event)
			if line.Fields["pilot"] != "off-peak" || line.Fields["spaces"] != int64(2) {
				test.Errorf("capacity compensation: %+v", line.Fields)
			}
		}
	}
	if !slices.Equal(compensations, []string{"promotion.funding-released", "promotion.capacity-released"}) {
		test.Fatalf("compensation callbacks, in order: %v", compensations)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var run struct {
			Status string   `json:"status"`
			Done   []string `json:"done"`
			Undone []string `json:"undone"`
		}
		_, err := tx.Get(documents.Sagas, "activate-promotion/declined", &run)
		if run.Status != "compensated" || !slices.Equal(run.Done, []string{"plan-capacity", "plan-funding"}) ||
			!slices.Equal(run.Undone, []string{"plan-funding", "plan-capacity"}) {
			test.Errorf("compensated saga: %+v", run)
		}
		if count := promotionCount(test, tx); count != 0 {
			test.Errorf("declined saga left %d promotions", count)
		}
		return err
	})
	if events := check.Outbox(test, pool, historyTopic); len(events) != 0 {
		test.Fatalf("declined promotion published %+v", events)
	}
	if response := check.Request(ctx, service, http.MethodPost, activationPath, "officer", declined); response.Code != http.StatusBadRequest {
		test.Fatalf("missing Idempotency-Key: %d", response.Code)
	}
}

func TestExistingKindsAndContractForms(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
VALUES ('lisbon', 'central', 'Central', ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))', 4326))`)
	deps := check.ConsumerDependencies(pool)
	const promotionTopic = "promotion.events"
	deps.Queue = &fake.Queue{Topics: map[string]bool{historyTopic: true, promotionTopic: true}}
	deps.Tokens = fake.Tokens{"officer": {
		UserID: "ana", Tenant: "lisbon", Roles: []string{"registry-importer"}, Grants: map[string][]string{"lisbon": {"write"}},
	}}
	service := check.Start(test, deps, func(deps platform.Dependencies) (factory.Service, error) {
		return app.Build(deps, importfacilities.Mount, promotionevents.Mount, pilothistory.Mount, showpilothistory.Mount, activatepromotion.Mount)
	})
	ctx := test.Context()
	response := check.Request(ctx, service, http.MethodPost, "/facility-imports", "officer", `{"id":"central","zone":"central","name":"Central garage","kind":"garage"}`)
	if response.Code != http.StatusAccepted {
		test.Fatalf("process: %d %s", response.Code, response.Body)
	}
	response = check.Request(ctx, service, http.MethodPost, activationPath, "officer", activation, [2]string{"Idempotency-Key", "activation"})
	if response.Code != http.StatusCreated {
		test.Fatalf("saga: %d %s", response.Code, response.Body)
	}
	promotion := check.Decode[activatepromotion.Output](test, response)
	events := check.Outbox(test, pool, historyTopic)
	if len(events) != 1 {
		test.Fatalf("projection events: %+v", events)
	}
	if err := check.Deliver(ctx, service, events[0]); err != nil {
		test.Fatal(err)
	}
	response = check.Request(ctx, service, http.MethodGet, historyPath, "officer", "")
	history := check.Decode[showpilothistory.Output](test, response)
	if response.Code != http.StatusOK || len(history.Promotions) != 1 || history.ActiveCount == nil || *history.ActiveCount != 1 {
		test.Fatalf("projection with optional summary: %d %s", response.Code, response.Body)
	}
	event := promotionevents.Event{ID: "joined", Type: "promotion.joined", PromotionID: promotion.ID}
	message := platform.Message{Topic: promotionTopic, ID: "joined", Tenant: "lisbon", Body: check.Body(test, event)}
	if err := check.Deliver(ctx, service, message); err != nil {
		test.Fatal(err)
	}
	if err := service.Stop(ctx); err != nil {
		test.Fatal(err)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var stored parking.Promotion
		if _, err := tx.Get("promotions", promotion.ID, &stored); err != nil {
			return err
		}
		if stored.Status != "joined" {
			test.Errorf("consumer stored status %q", stored.Status)
		}
		facility, err := tables.Facilities.Get(ctx, tx, "central")
		if facility.Kind != "garage" {
			test.Errorf("process stored facility %+v", facility)
		}
		return err
	})
}

func promotionCount(test *testing.T, tx platform.ReadTx) int {
	test.Helper()
	count := 0
	if err := tx.Scan("promotions", "", func(string, json.RawMessage) bool {
		count++
		return true
	}); err != nil {
		test.Error(err)
	}
	return count
}
