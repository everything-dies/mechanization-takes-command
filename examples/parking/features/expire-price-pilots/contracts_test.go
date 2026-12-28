package expirepricepilots

import (
	"testing"
	"time"
)

func TestPilotStatusBoundaries(test *testing.T) {
	start := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	for _, fixture := range []struct {
		name, before, want string
		at                 time.Time
	}{
		{"exact start", "scheduled", "active", start},
		{"exact end", "active", "ended", end},
		{"miss both boundaries", "scheduled", "ended", end.Add(time.Minute)},
		{"cancelled", "cancelled", "cancelled", start},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			if got := pilotStatus(fixture.before, start, end, fixture.at); got != fixture.want {
				test.Fatalf("status at %s = %s, want %s", fixture.at, got, fixture.want)
			}
		})
	}
}
