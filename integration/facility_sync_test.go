package integration

import (
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	syncparkingfacilities "github.com/fernandocamargo/contracts-experiment/service-contracts/features/sync-parking-facilities"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestAssetRegisterFacilitySync(test *testing.T) {
	const topic = "asset-registry.facilities"
	deps := check.ConsumerDependencies(storetest.New(test))
	queue := &fake.Queue{Topics: map[string]bool{topic: true}}
	deps.Queue = queue
	service := check.Start(test, deps, syncparkingfacilities.NewService)
	at := time.Date(2026, 6, 10, 8, 0, 0, 0, time.UTC)
	for _, delivery := range []struct {
		id       string
		offset   time.Duration
		capacity int
	}{
		{"initial", 0, 25},
		{"invalid-newer", 2 * time.Minute, -1},
		{"corrected", time.Minute, 40},
	} {
		snapshot := syncparkingfacilities.Event{
			CityID: "lisbon", FacilityID: "central-garage", Kind: "garage", Capacity: delivery.capacity,
			Active: true, UpdatedAt: at.Add(delivery.offset),
		}
		message := platform.Message{ID: delivery.id, Topic: topic, Attempt: 1, Body: check.Body(test, snapshot)}
		if err := check.Deliver(test.Context(), service, message); err != nil {
			test.Fatal(err)
		}
	}
	if dead := queue.DeadLetters(); len(dead) != 1 || dead[0].Message.ID != "invalid-newer" {
		test.Fatalf("unexpected dead letters: %v", dead)
	}
	var stored syncparkingfacilities.Event
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		_, err := tx.Get("asset-registry-facilities", "central-garage", &stored)
		return err
	})
	if stored.Capacity != 40 || !stored.UpdatedAt.Equal(at.Add(time.Minute)) {
		test.Fatalf("facility snapshot after invalid delivery: %+v", stored)
	}
}
