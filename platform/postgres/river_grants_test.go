package postgres_test

import (
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
)

func TestRiverApplicationGrants(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	rows, err := admin.Query(test.Context(), `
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
		  AND (acl.grantee = 0 OR pg_has_role('service_contracts_app'::regrole, NULLIF(acl.grantee, 0), 'USAGE'))`)
	if err != nil {
		test.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		test.Fatal(err)
	}
	want := []string{
		"public.river_job DELETE", "public.river_job INSERT", "public.river_job SELECT", "public.river_job UPDATE",
		"public.river_job_id_seq USAGE",
		"public.river_leader DELETE", "public.river_leader INSERT", "public.river_leader SELECT", "public.river_leader UPDATE",
		// Store.Pending reads River versions through rivermigrate.ExistingVersions.
		"public.river_migration SELECT",
		"public.river_queue DELETE", "public.river_queue INSERT", "public.river_queue SELECT", "public.river_queue UPDATE",
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		test.Errorf("River grants = %q, want %q", got, want)
	}
}
