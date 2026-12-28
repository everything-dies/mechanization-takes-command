// Package genruntime constructs handles for generated code only.
package genruntime

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/flag"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

// NewTable binds a generated row and column set to a table.
func NewTable[Row, Columns any](name string, tenant bool, columns Columns) store.Table[Row, Columns] {
	return store.NewTable[Row](relational.Key(), name, tenant, columns)
}

// NewColumn binds a generated field to its database column.
func NewColumn[Value, Row any](name string) store.Column[Value, Row] {
	return store.NewColumn[Value, Row](relational.Key(), name)
}

// Flag is the core key type exposed by a generated registry.
type Flag[T bool | string | int64] = flag.Key[T]

// NewFlag binds a generated flag to its registry key.
func NewFlag[T bool | string | int64](name string) Flag[T] { return flag.New[T](name) }
