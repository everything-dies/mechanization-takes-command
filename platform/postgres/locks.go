package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

const documentLockKey = "hashtextextended(jsonb_build_array($1::text, $2::text, $3::text)::text, 0)"

const (
	lockCloseTimeout           = 5 * time.Second
	regionalIdleTimeout        = 30 * time.Second
	regionalTransactionTimeout = time.Minute
	regionalHeartbeat          = 5 * time.Second
	regionalLockHeld           = `EXISTS (
		SELECT FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()
			AND classid = hashtext($1)::oid AND objid = hashtext($2)::oid
			AND objsubid = 2 AND granted AND mode = 'ExclusiveLock'
	)`
	acquireRegionalLock = "SELECT pg_backend_pid(), CASE WHEN " + regionalLockHeld +
		" THEN false ELSE pg_try_advisory_lock(hashtext($1), hashtext($2)) END"
)

type lockedConnection struct{ store *Store }
type regionalLockContext struct{ store *Store }

type regionalLockLimits struct {
	idle, transaction, heartbeat time.Duration
}

// Option configures a PostgreSQL store.
type Option func(*Store)

// WithRegionalLockLimits sets the session limits and preparation heartbeat interval.
func WithRegionalLockLimits(idle, transaction, heartbeat time.Duration) Option {
	return func(store *Store) {
		store.regionalLimits = regionalLockLimits{idle, transaction, heartbeat}
	}
}

type regionalLock struct {
	region, name string
	pid          int
}

func (lock regionalLock) check(ctx context.Context, connection interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) error {
	var held bool
	err := connection.QueryRow(ctx, "SELECT pg_backend_pid() = $3 AND "+regionalLockHeld, lock.region, lock.name, lock.pid).Scan(&held)
	if err != nil {
		return fmt.Errorf("%w: %w", platform.ErrRegionalLockLost, mapError(err))
	}
	if !held {
		return platform.ErrRegionalLockLost
	}
	return nil
}

// WithDocumentLock holds a tenant document lock before taking any transaction snapshot.
func (store *Store) WithDocumentLock(ctx context.Context, tenant string, table string, key string, work func(context.Context) error) error {
	return store.withDocumentLock(ctx, "SELECT true FROM pg_advisory_lock("+documentLockKey+")", tenant, table, key, work)
}

func (store *Store) withDocumentLock(ctx context.Context, query, tenant, table, key string, work func(context.Context) error) error {
	pooled, err := store.pool.Acquire(ctx)
	if err != nil {
		return mapError(err)
	}
	connection := pooled.Hijack()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockCloseTimeout)
		defer cancel()
		_ = connection.Close(cleanup)
	}()
	var acquired bool
	if err := connection.QueryRow(ctx, query, tenant, table, key).Scan(&acquired); err != nil {
		return mapError(err)
	}
	if !acquired {
		return fmt.Errorf("%w: outside definition is being ensured", platform.ErrUnavailable)
	}
	return work(context.WithValue(ctx, lockedConnection{store}, connection))
}

// WithRegionalLock runs preparation with a heartbeat, then commit on the pinned session.
// The acquired result distinguishes contention from an acquired lock.
func (store *Store) WithRegionalLock(ctx context.Context, region, name string, prepare, commit func(context.Context) error) (bool, error) {
	limits := store.regionalLimits
	if limits.heartbeat <= 0 || limits.idle.Milliseconds() <= limits.heartbeat.Milliseconds() || limits.transaction < time.Millisecond {
		return false, fmt.Errorf("%w: invalid regional lock session limits", platform.ErrUnavailable)
	}
	pooled, err := store.pool.Acquire(ctx)
	if err != nil {
		return false, mapError(err)
	}
	// Closing the pinned session releases its lock even when work is cancelled.
	connection := pooled.Hijack()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockCloseTimeout)
		defer cancel()
		_ = connection.Close(cleanup)
	}()

	// Refuse reentrant acquisition if a transaction pooler reuses a lock holder's backend.
	lock := regionalLock{region: region, name: name}
	var acquired bool
	err = connection.QueryRow(ctx, acquireRegionalLock, region, name).Scan(&lock.pid, &acquired)
	if err != nil || !acquired {
		return false, mapError(err)
	}
	if _, err := connection.Exec(ctx, `SELECT set_config('idle_session_timeout', $1, false),
		set_config('idle_in_transaction_session_timeout', $2, false)`,
		fmt.Sprintf("%dms", limits.idle.Milliseconds()), fmt.Sprintf("%dms", limits.transaction.Milliseconds())); err != nil {
		return true, mapError(err)
	}
	if err := lock.prepare(ctx, connection, limits.heartbeat, prepare); err != nil {
		return true, err
	}
	checkContext, cancel := context.WithTimeout(ctx, limits.heartbeat)
	defer cancel()
	if err := lock.check(checkContext, connection); err != nil {
		return true, err
	}
	ctx = context.WithValue(ctx, lockedConnection{store}, connection)
	return true, commit(context.WithValue(ctx, regionalLockContext{store}, lock))
}

func (lock regionalLock) prepare(ctx context.Context, connection *pgx.Conn, interval time.Duration, prepare func(context.Context) error) (err error) {
	preparation, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-ticker.C:
				checkContext, end := context.WithTimeout(ctx, interval)
				heartbeatError := lock.check(checkContext, connection)
				end()
				if heartbeatError != nil {
					cancel()
					done <- heartbeatError
					return
				}
			}
		}
	}()
	defer func() {
		close(stop)
		if heartbeatError := <-done; heartbeatError != nil {
			err = heartbeatError
		}
	}()
	return prepare(preparation)
}
