package promotionevents_test

import (
	"testing"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	promotionevents "github.com/everything-dies/mechanization-takes-command/features/promotion-events"
	"github.com/everything-dies/mechanization-takes-command/lib/parking"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestThreePromotionDeliveriesHaveOneEffectAndPoisonIsDeadLettered(test *testing.T) {
	deps := check.ConsumerDependencies(storetest.New(test))
	const topic = "promotion.events"
	queue := &fake.Queue{Topics: map[string]bool{topic: true}}
	deps.Queue = queue
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		_, err := tx.Put("promotions", "off-peak", parking.Promotion{ID: "off-peak", Status: "active"}, platform.Absent)
		return err
	})
	service := check.Start(test, deps, promotionevents.NewService)
	ctx := test.Context()
	deliver := func(id string, body []byte, attempt int) error {
		return check.Deliver(ctx, service, platform.Message{Topic: topic, ID: id, Tenant: "lisbon", Body: body, Attempt: attempt})
	}
	event := check.Body(test, promotionevents.Event{ID: "join", Type: "promotion.joined", PromotionID: "off-peak"})
	for attempt := 1; attempt <= 3; attempt++ {
		if err := deliver("message-one", event, attempt); err != nil {
			test.Fatal(err)
		}
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var promotion parking.Promotion
		version, err := tx.Get("promotions", "off-peak", &promotion)
		if version != 2 || promotion.Status != "joined" {
			test.Errorf("joined state %+v at version %d", promotion, version)
		}
		return err
	})
	if err := deliver("message-two", []byte("{not json"), 1); err != nil {
		test.Fatal(err)
	}
	unknown := check.Body(test, promotionevents.Event{ID: "unknown", Type: "promotion.unknown", PromotionID: "off-peak"})
	if err := deliver("message-three", unknown, 1); err != nil {
		test.Fatal(err)
	}
	withdrawn := check.Body(test, promotionevents.Event{ID: "withdraw", Type: "promotion.withdrawn", PromotionID: "off-peak"})
	if err := deliver("message-four", withdrawn, 1); err != nil {
		test.Fatal(err)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var promotion parking.Promotion
		_, err := tx.Get("promotions", "off-peak", &promotion)
		if promotion.Status != "withdrawn" || len(queue.DeadLetters()) != 2 {
			test.Errorf("status %s, %d dead letters", promotion.Status, len(queue.DeadLetters()))
		}
		return err
	})
	missing := check.Body(test, promotionevents.Event{ID: "missing", Type: "promotion.joined", PromotionID: "later"})
	if err := deliver("message-five", missing, 1); err == nil {
		test.Fatal("the first delivery of a missing promotion was acknowledged")
	}
	if err := deliver("message-five", missing, 3); err != nil || len(queue.DeadLetters()) != 3 {
		test.Fatalf("at the attempt limit: %v, %d dead letters", err, len(queue.DeadLetters()))
	}
}
