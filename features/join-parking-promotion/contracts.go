// Package joinparkingpromotion proposes a garage's contribution to an off-peak parking promotion.
package joinparkingpromotion

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Input names the city's promotion and the garage's shared funding share.
type Input struct {
	City        string `json:"-" path:"city"`
	PromotionID string `json:"-" path:"id"`
	FacilityID  string `json:"facilityId"`
	SharePct    int    `json:"sharePct"`
}

// Output confirms the proposal awaiting partner confirmation.
type Output struct {
	AgreementID string `json:"agreementId"`
	Status      string `json:"status"`
}

// Validate checks the facility and its share of the promotion's cost.
func Validate(input Input) error {
	switch {
	case input.FacilityID == "":
		return platform.FieldError{Field: "facilityId", Message: "is required"}
	case input.SharePct < 1 || input.SharePct > 100:
		return platform.FieldError{Field: "sharePct", Message: "must be between 1 and 100"}
	default:
		return nil
	}
}

// Authorize requires a garage partner.
func Authorize(caller platform.Identity, _ Input) error {
	if caller.Partner == "" {
		return factory.Forbidden("partner identity is required")
	}
	return nil
}

// Same identifies a proposal by the promotion, facility and share.
func Same(input Input) any {
	return struct {
		PromotionID string
		FacilityID  string
		SharePct    int
	}{input.PromotionID, input.FacilityID, input.SharePct}
}

// Steps stores the garage's proposal in the authenticated city's scope.
func Steps(_ context.Context, env factory.Env, input Input) (Output, error) {
	output := Output{AgreementID: env.NewID(), Status: "proposed"}
	agreement := map[string]any{
		"id": output.AgreementID, "status": output.Status, "promotionId": input.PromotionID,
		"facilityId": input.FacilityID, "sharePct": input.SharePct, "partner": env.Caller.Partner,
	}
	if _, err := env.Tx.Put("promotion_agreements", output.AgreementID, agreement, platform.Absent); err != nil {
		return Output{}, err
	}
	return output, nil
}

// Audit identifies the proposed agreement.
func Audit(_ Input, output Output) factory.Change {
	return factory.Change{Subject: "promotion_agreements/" + output.AgreementID}
}
