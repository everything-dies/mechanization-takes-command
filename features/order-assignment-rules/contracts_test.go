package orderassignmentrules_test

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	orderassignmentrules "github.com/everything-dies/mechanization-takes-command/features/order-assignment-rules"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// TestMain runs the tests with PostgreSQL fixture cleanup.
func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

// TestConcurrentReordersPreservePositionsAndRetry checks the final order and recorded retries under contention.
func TestConcurrentReordersPreservePositionsAndRetry(test *testing.T) {
	const city = "lisbon"
	deps := check.Dependencies(storetest.New(test))
	check.Zone(test, deps, city)
	check.Tariff(test, deps, city)
	ctx := test.Context()
	identifiers := []string{"garage", "curb", "park", "station", "market"}
	check.Transaction(test, deps.Store, city, func(tx platform.Tx) error {
		facility := tables.Facility{ID: "central", ZoneID: "central", Name: "Central", Kind: "garage"}
		facility.UpdatedAt.Time, facility.UpdatedAt.Valid = deps.Clock.Now(), true
		if _, err := tables.Facilities.Put(ctx, tx, facility, platform.Absent); err != nil {
			return err
		}
		for index, identifier := range identifiers {
			rule := tables.AssignmentRule{ID: identifier, FacilityID: "central", TariffID: "central", Position: int64(index + 1)}
			if _, err := tables.AssignmentRules.Put(ctx, tx, rule, platform.Absent); err != nil {
				return err
			}
		}
		return nil
	})
	meter := &retryMeter{}
	deps.Meter = meter
	deps.Store = &overlappingStore{Store: deps.Store, bothStarted: make(chan struct{})}
	service := check.Start(test, deps, orderassignmentrules.NewService)
	const requests = 20
	start := make(chan struct{})
	answers := make(chan struct {
		code int
		body string
	}, requests)
	for index := range requests {
		offset := index % len(identifiers)
		order := append(append([]string{}, identifiers[offset:]...), identifiers[:offset]...)
		body := string(check.Body(test, orderassignmentrules.Input{Order: order}))
		go func() {
			<-start
			response := check.Request(ctx, service, http.MethodPut, "/cities/lisbon/assignment-rules/order", "officer", body)
			answers <- struct {
				code int
				body string
			}{response.Code, response.Body.String()}
		}()
	}
	close(start)
	succeeded, conflicted := 0, 0
	for range requests {
		answer := <-answers
		switch answer.code {
		case http.StatusOK:
			succeeded++
		case http.StatusConflict:
			conflicted++
		default:
			test.Errorf("reorder returned %d %s", answer.code, answer.body)
		}
	}
	retries := meter.retries.count.Load()
	if succeeded == 0 || retries == 0 {
		test.Fatalf("successful requests = %d, store_retries_total = %d", succeeded, retries)
	}
	check.Transaction(test, deps.Store, city, func(tx platform.Tx) error {
		rules := tables.AssignmentRules
		ordered, err := rules.Find(ctx, tx, store.All[tables.AssignmentRule](), rules.C.Position.Up())
		if err != nil {
			return err
		}
		if len(ordered) != len(identifiers) {
			return fmt.Errorf("stored %d rules, want %d", len(ordered), len(identifiers))
		}
		for index, rule := range ordered {
			if rule.Position != int64(index+1) || rule.Version != int64(succeeded+1) {
				return fmt.Errorf("rule %s has position %d and version %d after %d successful requests", rule.ID, rule.Position, rule.Version, succeeded)
			}
		}
		return nil
	})
	test.Logf("%d responses were 200, %d were 409, store_retries_total = %d", succeeded, conflicted, retries)
}

type overlappingStore struct {
	platform.Store
	started     atomic.Int64
	bothStarted chan struct{}
}

func (database *overlappingStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return database.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		if options.Isolation == platform.Serializable {
			switch database.started.Add(1) {
			case 1:
				<-database.bothStarted
			case 2:
				close(database.bothStarted)
			}
		}
		return work(tx)
	})
}

type retryMeter struct {
	noop.Meter
	retries retryCounter
}

func (meter *retryMeter) Int64Counter(name string, options ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	if name == "store_retries_total" {
		return &meter.retries, nil
	}
	return meter.Meter.Int64Counter(name, options...)
}

type retryCounter struct {
	noop.Int64Counter
	count atomic.Int64
}

func (counter *retryCounter) Add(_ context.Context, count int64, _ ...metric.AddOption) {
	counter.count.Add(count)
}
