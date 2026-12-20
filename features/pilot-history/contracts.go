// Package pilothistory maintains the promotions in a price pilot's history.
package pilothistory

import (
	"slices"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
)

// Event is one sequenced promotion update for a pilot.
type Event = parking.HistoryEvent

// View is the read model for one pilot.
type View = parking.PilotHistory

// Order supplies the pilot key and the sequence within that pilot.
func Order(event Event) (string, int64) { return event.PilotID, event.Sequence }

// Project replaces a promotion in place or appends it on first sight.
func Project(view View, event Event) (View, error) {
	view.Officer = event.Officer
	index := slices.IndexFunc(view.Promotions, func(promotion parking.Promotion) bool {
		return promotion.ID == event.Promotion.ID
	})
	if index < 0 {
		view.Promotions = append(view.Promotions, event.Promotion)
	} else {
		view.Promotions[index] = event.Promotion
	}
	return view, nil
}

// Audit identifies the change committed by this feature.
func Audit(event Event) factory.Change {
	return factory.Change{Subject: "pilot_history/" + event.PilotID}
}
