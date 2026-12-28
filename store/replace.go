package store

import (
	"context"
	"slices"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
	"github.com/jackc/pgx/v5"
)

// Replace exchanges the matching rows for replacement rows within the transaction.
// Each new row must match filter. Empty tenants use the transaction's city.
// Matched rows advance one version and new rows start at one.
func (table Table[Row, Columns]) Replace(ctx context.Context, transaction platform.Tx, filter Filter[Row], replacements []Row) error {
	if err := table.checkWrite(transaction); err != nil {
		return err
	}
	rows, err := backend(transaction)
	if err != nil {
		return err
	}
	condition := sqlbuilder.NewCond()
	predicate, arguments := condition.Args.CompileWithFlavor(filter.render(condition), sqlbuilder.PostgreSQL)
	columns := table.structure.Columns()
	version := slices.Index(columns, "version")
	copyColumns := slices.Delete(slices.Clone(columns), version, version+1)
	tenantColumn := slices.Index(columns, "tenant")
	err = rows.Replace(ctx, relational.Replacement{
		Table: table.name, TenantTable: table.tenant, Columns: columns, CopyColumns: copyColumns,
		Predicate: predicate, Arguments: arguments,
		Source: func(tenant string) pgx.CopyFromSource {
			return pgx.CopyFromSlice(len(replacements), func(index int) ([]any, error) {
				values := table.structure.Values(replacements[index])
				if table.tenant && values[tenantColumn] == "" {
					values[tenantColumn] = tenant
				}
				return slices.Delete(values, version, version+1), nil
			})
		},
	})
	if err == nil {
		recordRows(transaction, table.name, "replaced", int64(len(replacements)))
	}
	return err
}
