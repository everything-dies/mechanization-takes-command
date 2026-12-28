package store_test

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestTableVersionsAndTenantScope(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	tariffs := tables.Tariffs
	for _, tenant := range []string{"east", "west"} {
		run(test, database, platform.TxOptions{Tenant: tenant}, func(transaction platform.Tx) error {
			row := tariff("same", tenant)
			row.Tenant, row.Version = "spoofed", 55
			created, err := tariffs.Put(ctx, transaction, row, platform.Absent)
			if err != nil || created.Version != 1 || created.Tenant != tenant {
				test.Fatalf("insert = %+v, %v", created, err)
			}
			if _, duplicateError := tariffs.Put(ctx, transaction, row, platform.Absent); !errors.Is(duplicateError, platform.ErrConflict) {
				test.Fatalf("duplicate insert = %v", duplicateError)
			}
			row.Status = "active"
			updated, err := tariffs.Put(ctx, transaction, row, created.Version)
			if err != nil || updated.Status != "active" || updated.Version != 2 || updated.Tenant != tenant {
				test.Fatalf("update = %+v, %v", updated, err)
			}
			if _, staleError := tariffs.Put(ctx, transaction, row, created.Version); !errors.Is(staleError, platform.ErrConflict) {
				test.Fatalf("stale update = %v", staleError)
			}
			upserted, err := tariffs.Put(ctx, transaction, row, platform.Any)
			if err != nil || upserted.Version != 3 || upserted.Tenant != tenant {
				test.Fatalf("upsert = %+v, %v", upserted, err)
			}
			return nil
		})
	}
	run(test, database, platform.TxOptions{Tenant: "east"}, func(transaction platform.Tx) error {
		row, err := tariffs.Get(ctx, transaction, "same")
		if err != nil || row.Tenant != "east" || row.Name != "east" || row.Version != 3 {
			test.Fatalf("east get = %+v, %v", row, err)
		}
		if err := tariffs.Delete(ctx, transaction, "same"); err != nil {
			return err
		}
		if _, err := tariffs.Get(ctx, transaction, "same"); !errors.Is(err, platform.ErrNotFound) {
			test.Fatalf("deleted get = %v", err)
		}
		return nil
	})
	run(test, database, platform.TxOptions{Tenant: "west"}, func(transaction platform.Tx) error {
		row, err := tariffs.Get(ctx, transaction, "same")
		if err != nil || row.Tenant != "west" || row.Name != "west" {
			test.Fatalf("west get = %+v, %v", row, err)
		}
		return nil
	})
}

func TestTableFilterScanAndIteration(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	tariffs := tables.Tariffs
	run(test, database, platform.TxOptions{Tenant: "east", Scan: 2}, func(transaction platform.Tx) error {
		for _, row := range []tables.Tariff{
			tariff("b", "OFF 50% TODAY"), tariff("a", "Save 50 dollars"), tariff("c", "50 cents"),
		} {
			stored, err := tariffs.Put(ctx, transaction, row, platform.Any)
			if err != nil || stored.Version != 1 {
				test.Fatalf("upsert insert = %+v, %v", stored, err)
			}
		}
		if found, err := tariffs.Find(ctx, transaction, store.All[tables.Tariff]()); !errors.Is(err, store.ErrScanLimit) || found != nil {
			test.Fatalf("over limit = %+v, %v", found, err)
		}
		filter := tariffs.C.Name.Has("50%")
		found, err := tariffs.Find(ctx, transaction, filter)
		if err != nil || len(found) != 1 || found[0].ID != "b" {
			test.Fatalf("literal 50%% = %+v, %v", found, err)
		}
		found, err = tariffs.Find(ctx, transaction, store.Except(filter), tariffs.C.ID.Down())
		if err != nil || len(found) != 2 || found[0].ID != "c" || found[1].ID != "a" {
			test.Fatalf("at limit in descending order = %+v, %v", found, err)
		}
		var visited []string
		if eachError := tariffs.Each(ctx, transaction, store.All[tables.Tariff](), func(row tables.Tariff) bool {
			visited = append(visited, row.ID)
			return len(visited) < 2
		}, tariffs.C.ID.Down()); eachError != nil || !slices.Equal(visited, []string{"c", "b"}) {
			test.Fatalf("iteration = %v, %v", visited, eachError)
		}
		if deleteError := tariffs.DeleteWhere(ctx, transaction, filter); deleteError != nil {
			return deleteError
		}
		count, err := tariffs.Count(ctx, transaction, store.All[tables.Tariff]())
		if err != nil || count != 2 {
			test.Fatalf("count after delete = %d, %v", count, err)
		}
		return nil
	})
}

func TestParkingForeignKeysAndGeometry(test *testing.T) {
	pool := storetest.New(test)
	database := postgres.New(pool)
	ctx := test.Context()
	var protected int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_class WHERE relrowsecurity AND relforcerowsecurity AND oid IN
		    ('public.tariffs'::regclass, 'public.rate_bands'::regclass, 'public.zones'::regclass,
		     'public.facilities'::regclass, 'public.assignment_rules'::regclass, 'public.daily_coverage'::regclass)
	`).Scan(&protected); err != nil || protected != 6 {
		test.Fatalf("forced tenant policies = %d, %v", protected, err)
	}
	run(test, database, platform.TxOptions{Tenant: "west"}, func(transaction platform.Tx) error {
		_, err := tables.Tariffs.Put(ctx, transaction, tariff("one", "West"), platform.Absent)
		return err
	})
	err := database.Transaction(ctx, platform.TxOptions{Tenant: "east"}, func(transaction platform.Tx) error {
		_, err := tables.RateBands.Put(ctx, transaction, tables.RateBand{
			ID: "one", TariffID: "one", Hourly: 400,
			StartsAt: pgtype.Time{Valid: true}, EndsAt: pgtype.Time{Microseconds: time.Hour.Microseconds(), Valid: true},
		}, platform.Absent)
		if !errors.Is(err, platform.ErrRejected) {
			return fmt.Errorf("cross-tenant foreign key: %w", err)
		}
		return err
	})
	if !errors.Is(err, platform.ErrRejected) {
		test.Fatal(err)
	}
	shape, err := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[10,20],[11,20],[11,21],[10,20]]]}`))
	if err != nil {
		test.Fatal(err)
	}
	run(test, database, platform.TxOptions{Tenant: "east"}, func(transaction platform.Tx) error {
		if _, err := tables.Zones.Put(ctx, transaction, tables.Zone{ID: "park", Name: "Park", Boundary: shape}, platform.Absent); err != nil {
			return err
		}
		zone, err := tables.Zones.Get(ctx, transaction, "park")
		if err != nil || !reflect.DeepEqual(zone.Boundary, shape) {
			test.Fatalf("geometry round trip = %+v, %v", zone.Boundary, err)
		}
		return nil
	})
}

func tariff(id, name string) tables.Tariff {
	return tables.Tariff{ID: id, Name: name, Status: "draft", UpdatedAt: pgtype.Timestamptz{Time: time.Unix(1, 0), Valid: true}}
}

func run(test *testing.T, database platform.Store, options platform.TxOptions, work func(platform.Tx) error) {
	test.Helper()
	if err := database.Transaction(test.Context(), options, work); err != nil {
		test.Fatal(err)
	}
}

func TestTariffDeleteCascadesOnlyInItsCity(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	for _, city := range []string{"lisbon", "porto"} {
		run(test, database, platform.TxOptions{Tenant: city}, func(transaction platform.Tx) error {
			if _, err := tables.Tariffs.Put(ctx, transaction, tariff("central", city), platform.Absent); err != nil {
				return err
			}
			_, err := tables.RateBands.Put(ctx, transaction, tables.RateBand{
				ID: "morning", TariffID: "central", Hourly: 400,
				StartsAt: pgtype.Time{Valid: true}, EndsAt: pgtype.Time{Microseconds: time.Hour.Microseconds(), Valid: true},
			}, platform.Absent)
			return err
		})
	}
	run(test, database, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		return tables.Tariffs.Delete(ctx, transaction, "central")
	})
	for _, city := range []string{"lisbon", "porto"} {
		run(test, database, platform.TxOptions{Tenant: city, ReadOnly: true}, func(transaction platform.Tx) error {
			parent, parentError := tables.Tariffs.Get(ctx, transaction, "central")
			child, childError := tables.RateBands.Get(ctx, transaction, "morning")
			if city == "lisbon" {
				if !errors.Is(parentError, platform.ErrNotFound) || !errors.Is(childError, platform.ErrNotFound) {
					test.Fatalf("deleted parent and child = %v, %v", parentError, childError)
				}
			} else if parentError != nil || childError != nil || parent.Tenant != city || child.Tenant != city || child.TariffID != parent.ID {
				test.Fatalf("surviving parent and child = %+v, %+v, %v, %v", parent, child, parentError, childError)
			}
			return nil
		})
	}
}
