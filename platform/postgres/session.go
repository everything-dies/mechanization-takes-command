package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

// CheckSessionMode requires an RLS-bound role and probes backend affinity across transactions.
func (store *Store) CheckSessionMode(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	first, err := store.pool.Acquire(ctx)
	if err != nil {
		return mapError(err)
	}
	defer first.Release()
	var before int
	var bypassesRowSecurity bool
	if err = first.QueryRow(ctx, `
		SELECT pg_backend_pid(), EXISTS (
			SELECT FROM pg_roles WHERE rolname IN (current_user, session_user) AND (rolsuper OR rolbypassrls)
		)`).Scan(&before, &bypassesRowSecurity); err != nil {
		return mapError(err)
	}
	if bypassesRowSecurity {
		return fmt.Errorf("%w: PostgreSQL connection roles must obey row-level security", platform.ErrUnavailable)
	}

	// A second client pins its backend while the first client checks its session again.
	second, err := pgx.ConnectConfig(ctx, store.pool.Config().ConnConfig)
	if err != nil {
		return mapError(err)
	}
	defer func() { _ = second.Close(context.WithoutCancel(ctx)) }()
	return mapError(pgx.BeginFunc(ctx, second, func(transaction pgx.Tx) error {
		var peer, after int
		if err := transaction.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&peer); err != nil {
			return err
		}
		if before != peer {
			if err := first.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&after); err != nil {
				return err
			}
			if before == after {
				return checkTenantPolicies(ctx, transaction)
			}
		}
		return fmt.Errorf("%w: PostgreSQL requires a direct or session-mode connection", platform.ErrUnavailable)
	}))
}
