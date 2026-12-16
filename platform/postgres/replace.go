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
		if _, err := transaction.Exec(ctx, "DELETE FROM "+target+" WHERE "+replacement.Predicate, replacement.Arguments...); err != nil {
			return err
		}
		columnNames := make([]string, len(replacement.Columns))
		for index, column := range replacement.Columns {
			columnNames[index] = pgx.Identifier{column}.Sanitize()
		}
		columns := strings.Join(columnNames, ", ")
		if _, err := transaction.Exec(ctx, "INSERT INTO "+target+" ("+columns+") SELECT "+columns+" FROM "+staging); err != nil {
			if databaseError, ok := errors.AsType[*pgconn.PgError](err); ok && databaseError.Code == "42501" {
				return fmt.Errorf("%w: %w", platform.ErrRejected, err)
			}
			return err
		}
		_, err := transaction.Exec(ctx, "DROP TABLE "+staging)
		return err
	}))
}
