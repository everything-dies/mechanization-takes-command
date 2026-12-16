package postgres

import (
	"context"
	"time"
)

const documentLockKey = "hashtextextended(jsonb_build_array($1::text, $2::text, $3::text)::text, 0)"

type lockedConnection struct{ store *Store }

// WithDocumentLock holds a tenant document lock before taking any transaction snapshot.
func (store *Store) WithDocumentLock(ctx context.Context, tenant string, table string, key string, work func(context.Context) error) error {
	pooled, err := store.pool.Acquire(ctx)
	if err != nil {
		return mapError(err)
	}
	connection := pooled.Hijack()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = connection.Close(cleanup)
	}()
	if _, err := connection.Exec(ctx, "SELECT pg_advisory_lock("+documentLockKey+")", tenant, table, key); err != nil {
		return mapError(err)
	}
	return work(context.WithValue(ctx, lockedConnection{store}, connection))
}

// WithRegionalLock runs work if it acquires the session lock for region and name.
// The acquired result distinguishes contention from work that ran.
func (store *Store) WithRegionalLock(ctx context.Context, region string, name string, work func() error) (bool, error) {
	pooled, err := store.pool.Acquire(ctx)
	if err != nil {
		return false, mapError(err)
	}
	// Closing the pinned session releases its lock even when work is cancelled.
	connection := pooled.Hijack()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = connection.Close(cleanup)
	}()

	// PostgreSQL keeps two-integer keys separate from the bigint keys of tenant locks.
	var acquired bool
	err = connection.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtext($1), hashtext($2))", region, name).Scan(&acquired)
	if err != nil || !acquired {
		return false, mapError(err)
	}
	return true, work()
}
