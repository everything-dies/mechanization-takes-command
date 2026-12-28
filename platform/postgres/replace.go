package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Replace stages a bulk write in a savepoint so a failed load preserves the original rows.
func (backend relationalTransaction) Replace(ctx context.Context, replacement relational.Replacement) error {
	return mapError(pgx.BeginFunc(ctx, backend.transaction.native, func(transaction pgx.Tx) error {
		tenant := backend.transaction.tenant
		scope := ""
		if replacement.TenantTable {
			scope = tenant
		}
		// Updating a guard row also detects stale snapshots at stronger isolation levels.
		if _, err := transaction.Exec(ctx, `
			INSERT INTO public.replace_guards (scope) VALUES (ARRAY[$1::text, $2::text])
			ON CONFLICT (scope) DO UPDATE SET scope = EXCLUDED.scope`, scope, replacement.Table); err != nil {
			return err
		}
		target := pgx.Identifier{"public", replacement.Table}.Sanitize()
		stagingTable := pgx.Identifier{"pg_temp", replacement.Table}
		staging := stagingTable.Sanitize()
		if _, err := transaction.Exec(ctx, "CREATE TEMP TABLE "+staging+" (LIKE "+target+" INCLUDING DEFAULTS) ON COMMIT DROP"); err != nil {
			return err
		}
		if err := registerGeometry(ctx, transaction.Conn()); err != nil {
			return err
		}
		if _, err := transaction.CopyFrom(ctx, stagingTable, replacement.CopyColumns, replacement.Source(tenant)); err != nil {
			return err
		}
		var outside bool
		if err := transaction.QueryRow(ctx, "SELECT EXISTS (SELECT FROM "+staging+" WHERE ("+replacement.Predicate+") IS NOT TRUE)",
			replacement.Arguments...).Scan(&outside); err != nil {
			return err
		}
		if outside {
			return fmt.Errorf("%w: replacement row does not match the filter", platform.ErrRejected)
		}
		match := "target.id = (source.item).id"
		if replacement.TenantTable {
			match += " AND target.tenant = (source.item).tenant"
			// Wait for in-flight submissions before checking guards in a fresh statement snapshot.
			if _, err := transaction.Exec(ctx, "SELECT count(*) FROM (SELECT FROM "+target+" WHERE "+replacement.Predicate+" FOR UPDATE) AS locked",
				replacement.Arguments...); err != nil {
				return err
			}
			var guarded bool
			check := fmt.Sprintf(`SELECT EXISTS (SELECT FROM %s WHERE (%s) AND (tenant, id) IN
				(SELECT tenant, row_id FROM public.flow_guards WHERE row_table = $%d))`,
				target, replacement.Predicate, len(replacement.Arguments)+1)
			if err := transaction.QueryRow(ctx, check, append(replacement.Arguments, replacement.Table)...).Scan(&guarded); err != nil {
				return err
			}
			if guarded {
				return platform.ErrGuarded
			}
		}
		var columns, values, updates []string
		for _, column := range replacement.Columns {
			name := pgx.Identifier{column}.Sanitize()
			value := "(source.item)." + name
			switch column {
			case "tenant", "id":
			case "version":
				value = "1"
				updates = append(updates, "version = target.version + 1")
			default:
				updates = append(updates, name+" = "+value)
			}
			columns = append(columns, name)
			values = append(values, value)
		}
		// Keep the filter bound to target columns, so an existing key outside the scope conflicts on insert.
		merge := fmt.Sprintf(`MERGE INTO %s AS target USING (SELECT staged AS item FROM %s AS staged) AS source
			ON %s AND (%s)
			WHEN MATCHED THEN UPDATE SET %s
			WHEN NOT MATCHED BY TARGET THEN INSERT (%s) VALUES (%s)
			WHEN NOT MATCHED BY SOURCE AND (%s) THEN DELETE`,
			target, staging, match, replacement.Predicate, strings.Join(updates, ", "),
			strings.Join(columns, ", "), strings.Join(values, ", "), replacement.Predicate)
		if _, err := transaction.Exec(ctx, merge, replacement.Arguments...); err != nil {
			if databaseError, ok := errors.AsType[*pgconn.PgError](err); ok {
				switch databaseError.Code {
				case "42501":
					return fmt.Errorf("%w: %w", platform.ErrRejected, err)
				case "21000": // Multiple source rows matched one target key.
					return fmt.Errorf("%w: %w", platform.ErrConflict, err)
				}
			}
			return err
		}
		_, err := transaction.Exec(ctx, "DROP TABLE "+staging)
		return err
	}))
}
