package platform

import (
	"context"
	"encoding/json"
)

// Store is the transactional database for one region.
type Store interface {
	// Transaction runs work atomically in the scope given by options. An error from work rolls back.
	Transaction(ctx context.Context, options TxOptions, work func(Tx) error) error
	// Pending returns the migrations the database has yet to apply.
	Pending(ctx context.Context) ([]string, error)
}

// TxOptions sets the tenant scope, isolation and write access for a transaction.
type TxOptions struct {
	Tenant    string
	Isolation Isolation
	ReadOnly  bool
	// Scan is the maximum row count per Find. Zero selects 1000.
	Scan int
}

// EveryTenant is the reserved scope for a read-only transaction across the region.
const EveryTenant = "*"

// Isolation is the transaction isolation level.
type Isolation string

const (
	// ReadCommitted is the default isolation level, also selected by the zero value.
	ReadCommitted Isolation = "read committed"
	// RepeatableRead reads from a consistent transaction snapshot.
	RepeatableRead Isolation = "repeatable read"
	// Serializable requires the outcome to be equivalent to serial execution.
	Serializable Isolation = "serializable"
)

// Any is the expected version for a write that does not check the version.
const Any int64 = -1

// Absent is the expected version for a write that must create the row.
const Absent int64 = 0

// ReadTx reads documents from a transaction.
type ReadTx interface {
	// Get reads a row into value, and returns its version. ErrNotFound when there is no row.
	Get(table string, key string, value any) (version int64, err error)
	// Scan calls each for every row whose key starts with prefix, in key order, until each returns false.
	Scan(table string, prefix string, each func(key string, raw json.RawMessage) bool) error
}

// Tx reads and changes documents and stages events in one transaction.
type Tx interface {
	ReadTx
	// Put writes a row if its current version is expected (Any skips the check, Absent requires no row).
	// It returns the new version, or ErrConflict.
	Put(table string, key string, value any, expected int64) (version int64, err error)
	// Delete removes a row.
	Delete(table string, key string) error
	// Lock holds the row's lock until the transaction ends. Another transaction that locks it waits.
	Lock(table string, key string) error
	// Publish stages an event in this transaction. An enqueue error requires rollback.
	Publish(topic string, message Message) error
}

// Rows executes statements built by the store package within the transaction.
type Rows interface {
	Query(ctx context.Context, into any, sql string, args ...any) error
	Each(ctx context.Context, row any, each func() bool, sql string, args ...any) error
	Exec(ctx context.Context, sql string, args ...any) (affected int64, err error)
	Copy(ctx context.Context, table string, columns []string, rows [][]any) (int64, error)
}

// Point is a WGS 84 point in longitude, latitude order.
type Point struct {
	Lon, Lat float64
}

// Area holds a WGS 84 multipolygon as polygons of rings of points.
type Area struct {
	Polygons [][][]Point
}
