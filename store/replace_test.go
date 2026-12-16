package store_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var coverageDay = pgtype.Date{Time: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), Valid: true}

func coverageRows(prefix string, first, count int) []tables.DailyCoverageRow {
	rows := make([]tables.DailyCoverageRow, count)
	for index := range rows {
		facility := strconv.Itoa(first + index)
		rows[index] = tables.DailyCoverageRow{ID: prefix + facility, FacilityID: facility, TariffID: "day-rate", Day: coverageDay}
	}
	return rows
}

func coverageDatabase(test *testing.T, facilities int) platform.Store {
	test.Helper()
	return postgres.New(storetest.New(test,
		`INSERT INTO public.zones (tenant, id, name, boundary)
		 SELECT city, 'central', 'Central', ST_Multi(ST_MakeEnvelope(10, 20, 12, 22, 4326))
		 FROM (VALUES ('lisbon'), ('porto')) AS cities(city)`,
		`INSERT INTO public.tariffs (tenant, id, name, status, updated_at)
		 SELECT city, 'day-rate', 'Day rate', 'active', now()
		 FROM (VALUES ('lisbon'), ('porto')) AS cities(city)`,
		fmt.Sprintf(`INSERT INTO public.facilities (tenant, id, zone_id, name, kind, updated_at)
		 SELECT city, number::text, 'central', 'Curb', 'curb', now()
		 FROM (VALUES ('lisbon'), ('porto')) AS cities(city)
		 CROSS JOIN generate_series(1, %d) AS number
		 WHERE city = 'lisbon' OR number = 1`, facilities)))
}

func TestReplaceReaderSeesOnlyCommittedCoverage(test *testing.T) {
	const oldCount, newCount = 3, 200_000
	database := coverageDatabase(test, newCount)
	ctx, cancel := context.WithTimeout(test.Context(), time.Minute)
	defer cancel()
	coverage := tables.DailyCoverage
	filter := coverage.C.Day.Is(coverageDay)
	writer := platform.TxOptions{Tenant: "lisbon"}
	run(test, database, writer, func(transaction platform.Tx) error {
		return coverage.Replace(ctx, transaction, filter, coverageRows("old-", 1, oldCount))
	})
	rows := coverageRows("new-", 1, newCount)
	everythingStaged := make(chan struct{})
	observedOld := make(chan struct{})
	observedUncommitted := make(chan struct{})
	readerResult := make(chan error, 1)
	go func() {
		staged := everythingStaged
		readExisting, readUncommitted := false, false
		for {
			// Capture the phase before reading so this sample starts after the uncommitted write.
			select {
			case <-staged:
				readUncommitted = true
			default:
			}
			var count int64
			err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon", ReadOnly: true}, func(transaction platform.Tx) error {
				var err error
				count, err = coverage.Count(ctx, transaction, filter)
				return err
			})
			if err != nil {
				readerResult <- err
				return
			}
			switch count {
			case oldCount:
				if !readExisting {
					readExisting = true
					close(observedOld)
				}
				if readUncommitted {
					close(observedUncommitted)
					staged = nil
					readUncommitted = false
				}
			case newCount:
				readerResult <- nil
				return
			default:
				readerResult <- fmt.Errorf("reader saw %d rows", count)
				return
			}
		}
	}()
	select {
	case <-observedOld:
	case err := <-readerResult:
		test.Fatalf("initial read: %v", err)
	}
	start := time.Now()
	err := database.Transaction(ctx, writer, func(transaction platform.Tx) error {
		if err := coverage.Replace(ctx, transaction, filter, rows); err != nil {
			return err
		}
		close(everythingStaged)
		select {
		case <-observedUncommitted:
			return nil
		case err := <-readerResult:
			return fmt.Errorf("read before commit: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		test.Fatal(err)
	}
	test.Logf("200,000-row replace with row security: %s", time.Since(start))
	if err := <-readerResult; err != nil {
		test.Fatal(err)
	}
}

func TestReplaceConcurrentCoverageLeavesOneCompleteSet(test *testing.T) {
	database := coverageDatabase(test, 4)
	ctx, cancel := context.WithTimeout(test.Context(), 15*time.Second)
	defer cancel()
	coverage := tables.DailyCoverage
	filter := coverage.C.Day.Is(coverageDay)
	options := platform.TxOptions{Tenant: "lisbon"}
	firstStaged, secondStarted := make(chan struct{}), make(chan struct{})
	results := make(chan error, 2)
	go func() {
		results <- database.Transaction(ctx, options, func(transaction platform.Tx) error {
			if err := coverage.Replace(ctx, transaction, filter, coverageRows("first-", 1, 2)); err != nil {
				return err
			}
			close(firstStaged)
			select {
			case <-secondStarted:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-firstStaged:
	case err := <-results:
		test.Fatalf("first replacement: %v", err)
	}
	go func() {
		results <- database.Transaction(ctx, options, func(transaction platform.Tx) error {
			close(secondStarted)
			return coverage.Replace(ctx, transaction, filter, coverageRows("second-", 3, 2))
		})
	}()
	for range 2 {
		if err := <-results; err != nil {
			test.Fatal(err)
		}
	}
	assertCoverage(test, database, options, filter, []string{"second-3", "second-4"})
}

func TestReplaceRejectsStaleRepeatableReadSnapshot(test *testing.T) {
	database := coverageDatabase(test, 2)
	ctx := test.Context()
	coverage := tables.DailyCoverage
	filter := coverage.C.Day.Is(coverageDay)
	writer := platform.TxOptions{Tenant: "lisbon"}
	reader := platform.TxOptions{Tenant: "lisbon", Isolation: platform.RepeatableRead}
	err := database.Transaction(ctx, reader, func(transaction platform.Tx) error {
		if _, readError := coverage.Count(ctx, transaction, filter); readError != nil {
			return readError
		}
		if writeError := database.Transaction(ctx, writer, func(current platform.Tx) error {
			return coverage.Replace(ctx, current, filter, coverageRows("committed-", 1, 1))
		}); writeError != nil {
			return writeError
		}
		return coverage.Replace(ctx, transaction, filter, coverageRows("stale-", 2, 1))
	})
	if !errors.Is(err, platform.ErrRetryTransaction) {
		test.Fatalf("stale replacement returned %v", err)
	}
	assertCoverage(test, database, writer, filter, []string{"committed-1"})
}

func TestReplaceRejectionsAndRollbackPreserveCoverage(test *testing.T) {
	database := coverageDatabase(test, 3)
	ctx := test.Context()
	coverage := tables.DailyCoverage
	filter := coverage.C.Day.Is(coverageDay)
	lisbon, porto := platform.TxOptions{Tenant: "lisbon"}, platform.TxOptions{Tenant: "porto"}
	for _, city := range []platform.TxOptions{lisbon, porto} {
		run(test, database, city, func(transaction platform.Tx) error {
			return coverage.Replace(ctx, transaction, filter, coverageRows("old-", 1, 1))
		})
	}

	anotherDay := coverageRows("other-day-", 1, 1)
	anotherDay[0].Day.Time = coverageDay.Time.AddDate(0, 0, 1)
	run(test, database, lisbon, func(transaction platform.Tx) error {
		return coverage.Replace(ctx, transaction, coverage.C.Day.Is(anotherDay[0].Day), anotherDay)
	})
	wrongCity := coverageRows("wrong-city-", 1, 1)
	wrongCity[0].Tenant = "porto"
	for _, fixture := range []struct {
		name string
		rows []tables.DailyCoverageRow
		code string
	}{
		{"wrong day", anotherDay, ""},
		{"wrong city", wrongCity, "42501"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			run(test, database, lisbon, func(transaction platform.Tx) error {
				err := coverage.Replace(ctx, transaction, filter, fixture.rows)
				if !errors.Is(err, platform.ErrRejected) {
					return fmt.Errorf("expected replacement rejection, got %w", err)
				}
				if fixture.code != "" {
					if databaseError, ok := errors.AsType[*pgconn.PgError](err); !ok || databaseError.Code != fixture.code {
						return fmt.Errorf("expected row security rejection, got %w", err)
					}
				}
				return nil
			})
			assertCoverage(test, database, lisbon, filter, []string{"old-1"})
		})
	}
	rollback := errors.New("roll back the entire transaction")
	err := database.Transaction(ctx, lisbon, func(transaction platform.Tx) error {
		if err := coverage.Replace(ctx, transaction, filter, coverageRows("should-roll-back-", 2, 1)); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		test.Fatalf("rollback returned %v", err)
	}
	assertCoverage(test, database, lisbon, filter, []string{"old-1"})
	assertCoverage(test, database, porto, filter, []string{"old-1"})
	assertCoverage(test, database, lisbon, coverage.C.Day.Is(anotherDay[0].Day), []string{"other-day-1"})
}

func assertCoverage(test *testing.T, database platform.Store, options platform.TxOptions, filter store.Filter[tables.DailyCoverageRow], expected []string) {
	test.Helper()
	run(test, database, options, func(transaction platform.Tx) error {
		rows, err := tables.DailyCoverage.Find(test.Context(), transaction, filter)
		if err != nil {
			return err
		}
		identifiers := make([]string, 0, len(rows))
		for _, row := range rows {
			identifiers = append(identifiers, row.ID)
			if row.Tenant != options.Tenant || row.Version != 1 {
				test.Errorf("replacement row = %+v", row)
			}
		}
		if !slices.Equal(identifiers, expected) {
			test.Errorf("coverage = %v, want %v", identifiers, expected)
		}
		return nil
	})
}
