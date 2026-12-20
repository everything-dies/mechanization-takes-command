package postgres

import (
	"testing"
	"time"

	"github.com/riverqueue/river"
)

func TestRelayPersistTimeout(test *testing.T) {
	for _, scenario := range []struct {
		name       string
		configured time.Duration
		want       time.Duration
	}{
		{"configured", 2 * time.Second, 2 * time.Second},
		{"default", 0, river.JobTimeoutDefault},
		{"unlimited attempt", -1, river.JobTimeoutDefault},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			worker := relayWorker{jobs: NewWorkerJobs(nil, river.Config{JobTimeout: scenario.configured})}
			if timeout := worker.persistTimeout(); timeout != scenario.want {
				test.Errorf("persistence timeout = %v, want %v", timeout, scenario.want)
			}
		})
	}
}
