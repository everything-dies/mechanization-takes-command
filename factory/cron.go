package factory

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/adhocore/gronx"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

var errInvalidCron = errors.New("cron must be a valid five-field UTC expression")

type cronOccurrences struct{ expression string }

// Cron resolves one deployment cron entry. Disabled schedules do not need an entry.
func Cron(deployment platform.Deployment, name string, enabled bool) (platform.Occurrences, bool, error) {
	if !enabled {
		return nil, false, nil
	}
	expression, ok := deployment.Cron[name]
	if !ok {
		return nil, false, fmt.Errorf("cron %q is missing from deployment configuration", name)
	}
	if expression == "-" {
		return nil, false, nil
	}
	if len(strings.Fields(expression)) != 5 || !gronx.IsValid(expression) {
		return nil, false, errInvalidCron
	}
	if _, err := gronx.NextTickAfter(expression, time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC), false); err != nil {
		return nil, false, fmt.Errorf("%w: expression has no valid occurrence", errInvalidCron)
	}
	return cronOccurrences{expression: expression}, true, nil
}

func (cron cronOccurrences) Next(after time.Time) (time.Time, error) {
	next, err := gronx.NextTickAfter(cron.expression, after.UTC(), false)
	if err != nil {
		return time.Time{}, err
	}
	return next.UTC().Truncate(time.Minute), nil
}

// Latest returns the most recent due UTC minute, coalescing any missed occurrences.
func (cron cronOccurrences) Latest(at time.Time) (time.Time, error) {
	previous, err := gronx.PrevTickBefore(cron.expression, at.UTC(), true)
	if err != nil {
		return time.Time{}, err
	}
	return previous.UTC().Truncate(time.Minute), nil
}

// IntervalOccurrence returns the shared UTC bucket for a fixed-interval trigger.
func IntervalOccurrence(at time.Time, interval time.Duration) (time.Time, error) {
	if interval <= 0 {
		return time.Time{}, errors.New("interval must be positive")
	}
	return at.UTC().Truncate(interval), nil
}

// Interval resolves one named fixed interval. Disabled schedules do not need an entry.
func Interval(deployment platform.Deployment, name string, enabled bool) (time.Duration, bool, error) {
	if !enabled {
		return 0, false, nil
	}
	interval, ok := deployment.Intervals[name]
	if !ok {
		return 0, false, fmt.Errorf("interval %q is missing from deployment configuration", name)
	}
	if interval <= 0 {
		return 0, false, errors.New("configured interval must be positive")
	}
	return interval, true, nil
}
