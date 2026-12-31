// Package postgres implements the platform store on PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store implements the platform store using an application connection pool.
type Store struct {
	pool           *pgxpool.Pool
	migrations     fs.FS
	regionalLimits regionalLockLimits
}

var _ platform.Store = (*Store)(nil)

// New wraps an application pool. The caller owns the pool's lifetime.
func New(pool *pgxpool.Pool, options ...Option) *Store {
	store := &Store{pool: pool, regionalLimits: regionalLockLimits{regionalIdleTimeout, regionalTransactionTimeout, regionalHeartbeat}}
	for _, option := range options {
		option(store)
	}
	return store
}

// Transaction runs work atomically with a database-enforced tenant scope.
func (store *Store) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	if options.Scan < 0 || options.Scan == math.MaxInt {
		return fmt.Errorf("%w: invalid scan limit %d", platform.ErrRejected, options.Scan)
	}
	if options.Tenant == "" {
		return fmt.Errorf("%w: transaction requires a tenant scope", platform.ErrRejected)
	}
	switch options.Isolation {
	case "", platform.ReadCommitted, platform.RepeatableRead, platform.Serializable:
	default:
		return fmt.Errorf("%w: unknown transaction isolation %q", platform.ErrRejected, options.Isolation)
	}
	isolation := options.Isolation
	if isolation == "" {
		isolation = platform.ReadCommitted
	}
	nativeOptions := pgx.TxOptions{IsoLevel: pgx.TxIsoLevel(isolation), AccessMode: pgx.ReadWrite}
	if options.ReadOnly || options.Tenant == platform.EveryTenant {
		nativeOptions.AccessMode = pgx.ReadOnly
	}
	var database interface {
		BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
	} = store.pool
	if connection, ok := ctx.Value(lockedConnection{store}).(*pgx.Conn); ok {
		database = connection
	}
	lock, hasRegionalLock := ctx.Value(regionalLockContext{store}).(regionalLock)
	fusedTenant := !hasRegionalLock && isSafeInlineTenant(options.Tenant)
	if fusedTenant {
		nativeOptions.BeginQuery = fusedBeginSQL(nativeOptions.IsoLevel, nativeOptions.AccessMode, options.Tenant)
	}
	return mapError(pgx.BeginTxFunc(ctx, database, nativeOptions, func(native pgx.Tx) error {
		if hasRegionalLock {
			if err := lock.check(ctx, native); err != nil {
				return err
			}
		}
		if !fusedTenant {
			if _, err := native.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", options.Tenant); err != nil {
				return err
			}
		}
		scan := options.Scan
		if scan == 0 {
			scan = 1000
		}
		return work(&transaction{ctx: ctx, native: native, tenant: options.Tenant, scan: scan})
	}))
}

func isSafeInlineTenant(tenant string) bool {
	if len(tenant) == 0 || len(tenant) > 128 {
		return false
	}
	for i := 0; i < len(tenant); i++ {
		c := tenant[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '-', '_', '.', ':', '*', '@', '/':
			continue
		default:
			return false
		}
	}
	return true
}

func fusedBeginSQL(iso pgx.TxIsoLevel, mode pgx.TxAccessMode, tenant string) string {
	var b strings.Builder
	b.Grow(len(tenant) + 96)
	b.WriteString("begin isolation level ")
	b.WriteString(string(iso))
	b.WriteByte(' ')
	b.WriteString(string(mode))
	b.WriteString("; select set_config('app.tenant', '")
	b.WriteString(tenant)
	b.WriteString("', true)")
	return b.String()
}

type transaction struct {
	ctx    context.Context
	native pgx.Tx
	tenant string
	scan   int
}

var _ platform.Tx = (*transaction)(nil)

func mapError(err error) error {
	var databaseError *pgconn.PgError
	var connectionError *pgconn.ConnectError
	var networkError net.Error
	var kind error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		kind = platform.ErrTimeout
	case errors.Is(err, pgx.ErrNoRows):
		kind = platform.ErrNotFound
	case errors.As(err, &databaseError):
		switch databaseError.Code {
		case "23503", "23514", "23502", "25006":
			kind = platform.ErrRejected
		case "23505":
			kind = platform.ErrConflict
		case "SC409":
			kind = platform.ErrGuarded
		case "40001", "40P01":
			kind = platform.ErrRetryTransaction
		case "57014":
			kind = platform.ErrTimeout
		case "57P01", "57P02", "57P03":
			kind = platform.ErrUnavailable
		default:
			if strings.HasPrefix(databaseError.Code, "08") {
				kind = platform.ErrUnavailable
			}
		}
	case errors.As(err, &connectionError), errors.As(err, &networkError), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		kind = platform.ErrUnavailable
	}
	if kind == nil || errors.Is(err, kind) {
		return err
	}
	return fmt.Errorf("%w: %w", kind, err)
}
