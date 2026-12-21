package postgres_test

import (
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRiverApplicationGrants(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	requireRiverGrants(test, admin, `
		SELECT table_schema || '.' || table_name || ' ' || privilege_type ||
		       CASE WHEN is_grantable = 'YES' THEN ' WITH GRANT OPTION' ELSE '' END
		FROM information_schema.role_table_grants
		WHERE grantee = 'service_contracts_app' AND starts_with(table_name, 'river_')
		UNION
		SELECT ns.nspname || '.' || relation.relname || ' ' || acl.privilege_type ||
		       CASE WHEN acl.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END
		FROM pg_class AS relation
		JOIN pg_namespace AS ns ON ns.oid = relation.relnamespace
		CROSS JOIN LATERAL aclexplode(relation.relacl) AS acl
		WHERE relation.relkind IN ('r', 'p', 'f', 'v', 'm', 'S') AND starts_with(relation.relname, 'river_')
		  AND (acl.grantee = 0 OR pg_has_role('service_contracts_app'::regrole, NULLIF(acl.grantee, 0), 'USAGE'))`, []string{
		"public.river_job DELETE", "public.river_job INSERT", "public.river_job SELECT", "public.river_job UPDATE",
		"public.river_job_id_seq USAGE",
		"public.river_leader DELETE", "public.river_leader INSERT", "public.river_leader SELECT", "public.river_leader UPDATE",
		// Store.Pending reads River versions through rivermigrate.ExistingVersions.
		"public.river_migration SELECT",
		"public.river_queue DELETE", "public.river_queue INSERT", "public.river_queue SELECT", "public.river_queue UPDATE",
	})
	requireRiverGrants(test, admin, `
		SELECT DISTINCT ns.nspname || '.' || relation.relname || '.' || attribute.attname || ' ' || acl.privilege_type ||
		       CASE WHEN acl.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END
		FROM pg_attribute AS attribute
		JOIN pg_class AS relation ON relation.oid = attribute.attrelid
		JOIN pg_namespace AS ns ON ns.oid = relation.relnamespace
		CROSS JOIN LATERAL aclexplode(attribute.attacl) AS acl
		WHERE relation.relkind IN ('r', 'p', 'f', 'v', 'm') AND starts_with(relation.relname, 'river_')
		  AND NOT attribute.attisdropped
		  AND (acl.grantee = 0 OR pg_has_role('service_contracts_app'::regrole, NULLIF(acl.grantee, 0), 'USAGE'))`, nil)
	requireRiverGrants(test, admin, `
		SELECT ns.nspname || '.' || routine.proname || '(' || oidvectortypes(routine.proargtypes) || ') EXECUTE' ||
		       CASE WHEN has_function_privilege('service_contracts_app', routine.oid, 'EXECUTE WITH GRANT OPTION')
		            THEN ' WITH GRANT OPTION' ELSE '' END
		FROM pg_proc AS routine
		JOIN pg_namespace AS ns ON ns.oid = routine.pronamespace
		WHERE starts_with(routine.proname, 'river_')
		  AND has_function_privilege('service_contracts_app', routine.oid, 'EXECUTE')`, []string{
		// River creates this function with PostgreSQL's default PUBLIC EXECUTE.
		"public.river_job_state_in_bitmask(bit, river_job_state) EXECUTE",
	})
}

func requireRiverGrants(test *testing.T, admin *pgxpool.Pool, query string, want []string) {
	test.Helper()
	rows, err := admin.Query(test.Context(), query)
	if err != nil {
		test.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		test.Fatal(err)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		test.Errorf("River grants = %q, want %q", got, want)
	}
}
