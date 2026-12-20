// Package promotionevents applies garage participation events to parking promotions.
package promotionevents

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/lib/parking"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Event records a garage's participation in a promotion.
type Event struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	PromotionID string `json:"promotionId"`
}

// Identify uses the event identity across deliveries.
func Identify(event Event) string { return event.ID }

// Handle records whether a garage joined or withdrew from the promotion.
func Handle(_ context.Context, env factory.Env, event Event) error {
	if event.ID == "" || event.PromotionID == "" {
		return platform.FieldError{Field: "event", Message: "must identify the event and the promotion"}
	}
	var status string
	switch event.Type {
	case "promotion.joined":
		status = "joined"
	case "promotion.withdrawn":
		status = "withdrawn"
	default:
		return platform.FieldError{Field: "type", Message: "is not a participation event"}
	}
	var promotion parking.Promotion
	version, err := env.Tx.Get("promotions", event.PromotionID, &promotion)
	if err != nil {
		return err
	}
	promotion.Status = status
	_, err = env.Tx.Put("promotions", event.PromotionID, promotion, version)
	return err
}

// Audit identifies the change committed by this feature.
func Audit(event Event) factory.Change {
	return factory.Change{Subject: "promotions/" + event.PromotionID, Detail: map[string]any{"event": event.Type}}
}
