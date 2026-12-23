package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
)

const AcquireRegionalLockForTest = acquireRegionalLock

// PinnedConnectionForTest gives the lock tests access to the commit session.
func PinnedConnectionForTest(ctx context.Context, store *Store) *pgx.Conn {
	return ctx.Value(lockedConnection{store}).(*pgx.Conn)
}
