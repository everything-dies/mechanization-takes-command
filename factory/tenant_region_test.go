package factory

import (
	"context"
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestTenantsWritesStayInDeploymentRegion(test *testing.T) {
	const localRegion, foreignRegion = "iberia", "central-europe"
	put := func(id, region string, expected int64) func(context.Context, platform.Tx) error {
		return func(ctx context.Context, tx platform.Tx) error {
			_, err := tables.Tenants.Put(ctx, tx, tables.Tenant{ID: id, Region: region, Name: "City setup"}, expected)
			return err
		}
	}
	for _, scenario := range []struct {
		name     string
		write    func(context.Context, platform.Tx) error
		rejected bool
	}{
		{name: "insert local city", write: put("porto", localRegion, platform.Absent)},
		{name: "upsert local city", write: put("lisbon", localRegion, platform.Any)},
		{name: "insert foreign city", write: put("porto", foreignRegion, platform.Absent), rejected: true},
		{name: "update foreign city", write: put("berlin", localRegion, 1), rejected: true},
		{name: "upsert foreign city", write: put("berlin", localRegion, platform.Any), rejected: true},
		{name: "delete foreign city", rejected: true, write: func(ctx context.Context, tx platform.Tx) error {
			return tables.Tenants.Delete(ctx, tx, "berlin")
		}},
		{name: "delete local and foreign cities", rejected: true, write: func(ctx context.Context, tx platform.Tx) error {
			return tables.Tenants.DeleteWhere(ctx, tx, tables.Tenants.C.ID.In("berlin", "lisbon"))
		}},
	} {
		test.Run(scenario.name, func(test *testing.T) {
			// Give the fixture role write access so the runtime guard is what refuses the operation.
			pool := storetest.New(test,
				"GRANT UPDATE, DELETE ON public.tenants TO service_contracts_app",
				"INSERT INTO public.tenants (id, region, name) VALUES ('berlin', 'central-europe', 'Berlin'), ('lisbon', 'iberia', 'Lisbon')")
			database := postgres.New(pool)
			runtime := New(platform.Dependencies{
				Deployment: platform.Deployment{Region: localRegion}, Store: database,
				Logger: &fake.Logger{}, Clock: fake.NewClock(),
			})
			endpoint := Endpoint[struct{}, struct{}, struct{}]{
				Name: "set-up-city", Shared: []string{"tenants"},
				Process: func(ctx context.Context, env Env, _ struct{}) error {
					if _, err := env.Tx.Put("city-setup", "record", true, platform.Absent); err != nil {
						return err
					}
					err := scenario.write(ctx, env.Tx)
					if scenario.rejected {
						if !errors.Is(err, platform.ErrRejected) {
							test.Errorf("tenant write = %v, want rejection", err)
						}
						return nil
					}
					return err
				},
			}
			err := endpoint.process(runtime, Services{}, job[struct{}]{caller: platform.Identity{Tenant: "lisbon"}})
			if scenario.rejected && !errors.Is(err, platform.ErrRejected) || !scenario.rejected && err != nil {
				test.Fatalf("city setup transaction = %v, want rejection %v", err, scenario.rejected)
			}
			ctx := test.Context()
			if err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
				var record bool
				_, err := tx.Get("city-setup", "record", &record)
				if scenario.rejected {
					if !errors.Is(err, platform.ErrNotFound) {
						test.Errorf("business record lookup = %v, want not found", err)
					}
				} else if err != nil || !record {
					test.Errorf("business record = %v, %v", record, err)
				}
				for _, city := range []tables.Tenant{
					{ID: "berlin", Region: foreignRegion, Name: "Berlin", Version: 1},
					{ID: "lisbon", Region: localRegion, Name: "Lisbon", Version: 1},
					{ID: "porto", Region: localRegion, Name: "City setup", Version: 1},
				} {
					if city.ID == "lisbon" && scenario.name == "upsert local city" {
						city.Name, city.Version = "City setup", 2
					}
					stored, err := tables.Tenants.Get(ctx, tx, city.ID)
					if city.ID == "porto" && scenario.name != "insert local city" {
						if !errors.Is(err, platform.ErrNotFound) {
							test.Errorf("Porto lookup = %v, want not found", err)
						}
					} else if err != nil || stored != city {
						test.Errorf("tenant %s = %+v, %v, want %+v", city.ID, stored, err, city)
					}
				}
				return nil
			}); err != nil {
				test.Fatal(err)
			}
		})
	}
}
