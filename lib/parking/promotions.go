// Package parking defines the parking promotion records shared by features.
package parking

// Promotion is an off-peak offer and the city's contribution in cents.
type Promotion struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	Contribution int64  `json:"contribution"`
}

// HistoryEvent changes one promotion in a price pilot's history.
type HistoryEvent struct {
	PilotID   string    `json:"pilotId"`
	Officer   string    `json:"officer"`
	Sequence  int64     `json:"sequence"`
	Promotion Promotion `json:"promotion"`
}

// PilotHistory is the promotion history that one pricing officer manages.
type PilotHistory struct {
	Officer    string      `json:"officer"`
	Promotions []Promotion `json:"promotions"`
}
