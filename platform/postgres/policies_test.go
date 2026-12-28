package postgres_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestStartupChecksTenantPolicies(test *testing.T) {
	for _, fixture := range []struct{ name, change, table string }{
		{"push_attempts and ensure_intents", "", ""},
		{"weak", "ALTER POLICY tenant_scope ON public.tariffs USING (true)", "tariffs"},
		{"extra", "CREATE POLICY other ON public.tariffs USING (true)", "tariffs"},
		{"missing", "DROP POLICY tenant_delete ON public.tariffs", "tariffs"},
		{"unforced", "ALTER TABLE public.tariffs NO FORCE ROW LEVEL SECURITY", "tariffs"},
		{"disabled", "ALTER TABLE public.tariffs DISABLE ROW LEVEL SECURITY", "tariffs"},
		{"unregistered", "CREATE TABLE public.extra (tenant text)", "extra"},
		{"weak exception", "ALTER POLICY tenant_update ON public.push_attempts WITH CHECK (true)", "push_attempts"},
		{"wrong role", "ALTER POLICY tenant_insert ON public.ensure_intents TO service_contracts_app", "ensure_intents"},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			pool := storetest.New(test)
			if fixture.change != "" {
				if _, err := storetest.Admin(test, pool).Exec(test.Context(), fixture.change); err != nil {
					test.Fatal(err)
				}
			}
			service, err := factory.Build(platform.Dependencies{Store: postgres.New(pool)})
			if err != nil {
				test.Fatal(err)
			}
			err = service.Start(test.Context())
			if fixture.table == "" {
				if err != nil {
					test.Fatal(err)
				}
			} else if !errors.Is(err, platform.ErrUnavailable) || !strings.Contains(err.Error(), "public."+fixture.table) {
				test.Fatalf("Start = %v, want policy failure on %s", err, fixture.table)
			}
			if err := service.Stop(test.Context()); err != nil {
				test.Fatal(err)
			}
		})
	}
}
