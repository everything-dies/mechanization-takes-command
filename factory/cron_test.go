package factory_test

import (
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestCronConfiguration(test *testing.T) {
	deployment := platform.Deployment{Cron: map[string]string{
		"minute": "* * * * *",
		"month":  "0 0 1 * *",
		"leap":   "0 0 29 2 *",
		"bad":    "0 0 0 * * *",
		"never":  "0 0 31 2 *",
		"off":    "-",
	}}
	if _, enabled, err := factory.Cron(deployment, "missing", false); err != nil || enabled {
		test.Fatalf("disabled region = (%v, %v), want disabled without configuration", enabled, err)
	}
	if _, enabled, err := factory.Cron(deployment, "off", true); err != nil || enabled {
		test.Fatalf("disabled cron = (%v, %v), want disabled", enabled, err)
	}
	if _, _, err := factory.Cron(deployment, "missing", true); err == nil {
		test.Fatal("missing cron was accepted")
	}
	if _, _, err := factory.Cron(deployment, "bad", true); err == nil {
		test.Fatal("six-field cron was accepted")
	}
	if _, _, err := factory.Cron(deployment, "never", true); err == nil {
		test.Fatal("cron with no possible occurrence was accepted")
	}

	cronFor := func(name string) interface {
		Next(time.Time) (time.Time, error)
		Latest(time.Time) (time.Time, error)
	} {
		test.Helper()
		configured, enabled, err := factory.Cron(deployment, name, true)
		if err != nil || !enabled {
			test.Fatalf("Cron(%q) = (%v, %v, %v)", name, configured, enabled, err)
		}
		occurrences, ok := configured.(interface {
			Next(time.Time) (time.Time, error)
			Latest(time.Time) (time.Time, error)
		})
		if !ok {
			test.Fatal("cron does not provide next and latest occurrences")
		}
		return occurrences
	}
	parse := func(value string) time.Time {
		test.Helper()
		parsed, err := time.Parse(time.RFC3339, value)
		if err != nil {
			test.Fatal(err)
		}
		return parsed
	}
	for _, fixture := range []struct {
		name, after, want string
	}{
		{"minute", "2026-03-31T23:59:59Z", "2026-04-01T00:00:00Z"},
		{"month", "2026-01-31T23:59:59Z", "2026-02-01T00:00:00Z"},
		{"leap", "2024-03-01T00:00:00Z", "2028-02-29T00:00:00Z"},
	} {
		got, err := cronFor(fixture.name).Next(parse(fixture.after))
		if err != nil || !got.Equal(parse(fixture.want)) || got.Location() != time.UTC {
			test.Errorf("Next(%s, %s) = %s, %v; want %s UTC", fixture.name, fixture.after, got, err, fixture.want)
		}
	}
	latest, err := cronFor("minute").Latest(parse("2026-03-31T23:59:59Z"))
	if err != nil || !latest.Equal(parse("2026-03-31T23:59:00Z")) {
		test.Errorf("restart at second 59 produced %s, %v; want the matching UTC minute", latest, err)
	}
	local := time.Date(2026, 4, 1, 2, 0, 0, 0, time.FixedZone("UTC+2", 2*60*60))
	next, err := cronFor("minute").Next(local)
	if err != nil || !next.Equal(parse("2026-04-01T00:01:00Z")) {
		test.Errorf("UTC boundary = %s, %v; want 2026-04-01T00:01:00Z", next, err)
	}
}

func TestIntervalOccurrence(test *testing.T) {
	configured, enabled, err := factory.Interval(platform.Deployment{Intervals: map[string]time.Duration{"sweep": 30 * time.Second}}, "sweep", true)
	if err != nil || !enabled || configured != 30*time.Second {
		test.Fatalf("Interval configuration = (%v, %v, %v)", configured, enabled, err)
	}
	interval := configured
	if _, enabled, err := factory.Interval(platform.Deployment{}, "missing", false); err != nil || enabled {
		test.Fatalf("disabled interval = (%v, %v), want disabled without configuration", enabled, err)
	}
	if _, _, err := factory.Interval(platform.Deployment{}, "missing", true); err == nil {
		test.Fatal("missing interval was accepted")
	}
	startedFirst := time.Date(2026, 4, 1, 12, 0, 1, 0, time.UTC)
	startedSecond := time.Date(2026, 4, 1, 12, 0, 29, 0, time.UTC)
	want := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	for _, at := range []time.Time{startedFirst, startedSecond, startedFirst.Add(5 * time.Minute)} {
		got, err := factory.IntervalOccurrence(at, interval)
		if err != nil || !got.Equal(at.Truncate(interval).UTC()) {
			test.Errorf("IntervalOccurrence(%s) = %s, %v", at, got, err)
		}
		if at.Equal(startedFirst) || at.Equal(startedSecond) {
			if !got.Equal(want) {
				test.Errorf("replica occurrence = %s; want shared bucket %s", got, want)
			}
		}
	}
	if _, err := factory.IntervalOccurrence(time.Now(), 0); err == nil {
		test.Error("zero interval was accepted")
	}
}
