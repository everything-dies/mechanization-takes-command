package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

// CheckSessionMode probes whether a PostgreSQL connection retains its backend across transactions.
func (store *Store) CheckSessionMode(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	first, err := store.pool.Acquire(ctx)
	if err != nil {
		return mapError(err)
	}
	defer first.Release()
	var before int
	if err = first.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&before); err != nil {
		return mapError(err)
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
				return nil
			}
		}
		return fmt.Errorf("%w: PostgreSQL requires a direct or session-mode connection", platform.ErrUnavailable)
	}))
}
