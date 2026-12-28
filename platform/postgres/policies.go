package postgres

import (
	"context"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

type tenantPolicy struct{ command, using, check string }

func tenantPolicies(read, write, remove string) map[string]tenantPolicy {
	return map[string]tenantPolicy{
		"tenant_scope":  {"r", read, ""},
		"tenant_insert": {"a", "", write},
		"tenant_update": {"w", write, write},
		"tenant_delete": {"d", remove, ""},
	}
}

const (
	cityWrite     = `((tenant = current_setting('app.tenant'::text, true)) AND (current_setting('app.tenant'::text, true) <> ALL (ARRAY[''::text, '*'::text])))`
	allCities     = `(current_setting('app.tenant'::text, true) = '*'::text)`
	regionalWrite = `(tenant = public.push_attempt_tenant())`
	owner         = `(CURRENT_USER = 'service_contracts_owner'::name)`
)

var standardPolicies = tenantPolicies(`((tenant = current_setting('app.tenant'::text, true)) OR `+allCities+")", cityWrite, cityWrite)

var policyExceptions = map[string]map[string]tenantPolicy{
	"public.ensure_intents": tenantPolicies("("+regionalWrite+" OR "+allCities+")", regionalWrite, regionalWrite),
	"public.push_attempts": tenantPolicies("("+regionalWrite+" OR "+allCities+" OR "+owner+")", regionalWrite,
		"("+regionalWrite+" OR ("+owner+` AND (updated_at < (statement_timestamp() - '7 days'::interval))))`),
}

func checkTenantPolicies(ctx context.Context, tx pgx.Tx) error {
	// Stabilize pg_get_expr's function qualification and interval literals.
	if _, err := tx.Exec(ctx, "SET LOCAL search_path = pg_catalog; SET LOCAL intervalstyle = postgres"); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `
		SELECT c.oid::regclass::text, c.relrowsecurity AND c.relforcerowsecurity,
		       count(p.oid) OVER (PARTITION BY c.oid),
		       coalesce(p.polname, ''), coalesce(p.polcmd::text, ''),
		       coalesce(p.polpermissive AND p.polroles = ARRAY[0::oid], false),
		       coalesce(pg_get_expr(p.polqual, c.oid), ''),
		       coalesce(pg_get_expr(p.polwithcheck, c.oid), '')
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid
		LEFT JOIN pg_policy p ON p.polrelid = c.oid
		WHERE c.relkind IN ('r','p') AND a.attname = 'tenant' AND NOT a.attisdropped
		  AND NOT starts_with(n.nspname, 'pg_') AND n.nspname <> 'information_schema'
		ORDER BY c.oid, p.polname`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var table, name string
		var forced, public bool
		var count int
		var policy tenantPolicy
		if err := rows.Scan(&table, &forced, &count, &name, &policy.command, &public, &policy.using, &policy.check); err != nil {
			return err
		}
		expected := policyExceptions[table]
		if expected == nil {
			expected = standardPolicies
		}
		if !forced {
			return fmt.Errorf("%w: %s must enable and force row-level security", platform.ErrUnavailable, table)
		}
		if count != len(expected) {
			return fmt.Errorf("%w: %s has %d tenant policies, want %d", platform.ErrUnavailable, table, count, len(expected))
		}
		if !public || expected[name] != policy {
			return fmt.Errorf("%w: unexpected tenant policy %s on %s", platform.ErrUnavailable, name, table)
		}
	}
	return rows.Err()
}
