// Package expirepricepilots applies price-pilot transitions at their stored times.
package expirepricepilots

import (
	"context"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

type Item = tables.PricePilot

type PilotEvent struct {
	ID     string    `json:"id"`
	Status string    `json:"status"`
	At     time.Time `json:"at"`
}

func Select(tick factory.Tick) store.Filter[Item] {
	now := store.Instant(tick.StartedAt)
	return store.Either(
		store.All(tables.PricePilots.C.Status.Is("scheduled"), tables.PricePilots.C.StartsAt.Until(now)),
		store.All(tables.PricePilots.C.Status.Is("active"), tables.PricePilots.C.EndsAt.Until(now)),
		store.All(tables.PricePilots.C.Status.Is("scheduled"), tables.PricePilots.C.EndsAt.Until(now)),
	)
}

func Reconcile(ctx context.Context, env factory.Env, pilot Item, tick factory.Tick) error {
	now := tick.StartedAt.UTC()
	if pilot.Status == pilotStatus(pilot.Status, pilot.StartsAt.Time, pilot.EndsAt.Time, now) {
		return nil
	}
	pilot.Status = pilotStatus(pilot.Status, pilot.StartsAt.Time, pilot.EndsAt.Time, now)
	if _, err := tables.PricePilots.Put(ctx, env.Tx, pilot, pilot.Version); err != nil {
		return err
	}
	return env.Publish("price-pilot.changed", PilotEvent{ID: pilot.ID, Status: pilot.Status, At: now})
}

func pilotStatus(status string, startsAt, endsAt, now time.Time) string {
	switch {
	case status == "scheduled" && !now.Before(startsAt):
		if !now.Before(endsAt) {
			return "ended"
		}
		return "active"
	case status == "active" && !now.Before(endsAt):
		return "ended"
	default:
		return status
	}
}

// Audit identifies the change committed by this feature.
func Audit(item Item, _ factory.Tick) factory.Change {
	return factory.Change{Subject: "price_pilots/" + item.ID}
}
