package postgres_test

import (
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const securityDefinerAuditQuery = `
	SELECT ns.nspname || '.' || routine.proname || '(' || oidvectortypes(routine.proargtypes) || ')' ||
	       ' owner=' || pg_get_userbyid(routine.proowner) ||
	       ' config=' || COALESCE(array_to_string(routine.proconfig, ', '), '') ||
	       ' execute=' || COALESCE((
	           SELECT string_agg(
	               CASE WHEN acl.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(acl.grantee) END,
	               ', ' ORDER BY CASE WHEN acl.grantee = 0 THEN '' ELSE pg_get_userbyid(acl.grantee) END
	           )
	           FROM aclexplode(COALESCE(routine.proacl, acldefault('f', routine.proowner))) AS acl
	           WHERE acl.privilege_type = 'EXECUTE'
	       ), '')
	FROM pg_proc AS routine
	JOIN pg_namespace AS ns ON ns.oid = routine.pronamespace
	WHERE routine.prosecdef
	  AND ns.nspname NOT IN ('pg_catalog', 'information_schema')
	  AND NOT EXISTS (
	      SELECT FROM pg_depend
	      WHERE classid = 'pg_proc'::regclass AND objid = routine.oid
	        AND refclassid = 'pg_extension'::regclass AND deptype = 'e'
	  )`

const triggerAuditQuery = `
	SELECT ns.nspname || '.' || relation.relname || ' ' || trig.tgname || ' ' ||
	       fn_ns.nspname || '.' || fn.proname || '(' || oidvectortypes(fn.proargtypes) || ') ' ||
	       trig.tgenabled::text
	FROM pg_trigger AS trig
	JOIN pg_class AS relation ON relation.oid = trig.tgrelid
	JOIN pg_namespace AS ns ON ns.oid = relation.relnamespace
	JOIN pg_proc AS fn ON fn.oid = trig.tgfoid
	JOIN pg_namespace AS fn_ns ON fn_ns.oid = fn.pronamespace
	WHERE NOT trig.tgisinternal
	  AND NOT EXISTS (
	      SELECT FROM pg_depend
	      WHERE classid = 'pg_trigger'::regclass AND objid = trig.oid
	        AND refclassid = 'pg_extension'::regclass AND deptype = 'e'
	  )
	UNION ALL
	SELECT 'event:' || evt.evtevent || ' ' || evt.evtname || ' ' ||
	       fn_ns.nspname || '.' || fn.proname || '(' || oidvectortypes(fn.proargtypes) || ') ' ||
	       evt.evtenabled::text
	FROM pg_event_trigger AS evt
	JOIN pg_proc AS fn ON fn.oid = evt.evtfoid
	JOIN pg_namespace AS fn_ns ON fn_ns.oid = fn.pronamespace
	WHERE NOT EXISTS (
	    SELECT FROM pg_depend
	    WHERE classid = 'pg_event_trigger'::regclass AND objid = evt.oid
	      AND refclassid = 'pg_extension'::regclass AND deptype = 'e'
	)`

var expectedSecurityDefinerFunctions = []string{
	"public.enforce_zone_limit() owner=service_contracts_owner config=search_path=pg_catalog, public execute=service_contracts_owner",
	"public.lock_tracked_capacity(text, text, text) owner=service_contracts_owner config=search_path=pg_catalog, public execute=service_contracts_app, service_contracts_owner",
	"public.prune_push_attempts() owner=service_contracts_owner config=search_path=pg_catalog execute=service_contracts_app, service_contracts_owner",
}

var expectedTriggers = []string{
	"public.price_pilots guard_columns public.enforce_guarded_columns() O",
	"public.zones zones_city_limit public.enforce_zone_limit() O",
}

func TestCatalogSecurityDefinerFunctionsAndTriggers(test *testing.T) {
	test.Run("migrated database", func(test *testing.T) {
		pool := storetest.New(test)
		requireCatalogAudit(test, pool, securityDefinerAuditQuery, expectedSecurityDefinerFunctions)
		requireCatalogAudit(test, pool, triggerAuditQuery, expectedTriggers)
	})

	test.Run("rejects unexpected definer and trigger", func(test *testing.T) {
		pool := storetest.New(test,
			`SET LOCAL ROLE service_contracts_owner`,
			`CREATE FUNCTION public.unexpected_tariff_guard() RETURNS trigger
			 LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
			 BEGIN
			     RETURN NEW;
			 END;
			 $$`,
			`CREATE TRIGGER unexpected_tariff_trigger AFTER INSERT ON public.tariffs
			 FOR EACH ROW EXECUTE FUNCTION public.unexpected_tariff_guard()`,
		)
		wantFunctions := append(slices.Clone(expectedSecurityDefinerFunctions),
			"public.unexpected_tariff_guard() owner=service_contracts_owner config=search_path=pg_catalog execute=PUBLIC, service_contracts_owner")
		wantTriggers := append(slices.Clone(expectedTriggers),
			"public.tariffs unexpected_tariff_trigger public.unexpected_tariff_guard() O")
		requireCatalogAudit(test, pool, securityDefinerAuditQuery, wantFunctions)
		requireCatalogAudit(test, pool, triggerAuditQuery, wantTriggers)
	})
}

func requireCatalogAudit(test *testing.T, pool *pgxpool.Pool, query string, want []string) {
	test.Helper()
	rows, err := pool.Query(test.Context(), query)
	if err != nil {
		test.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		test.Fatal(err)
	}
	slices.Sort(got)
	wantSorted := slices.Clone(want)
	slices.Sort(wantSorted)
	if !slices.Equal(got, wantSorted) {
		test.Errorf("catalog audit = %q, want %q", got, wantSorted)
	}
}
