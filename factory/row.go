package factory

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type resourceTable[Row any] interface {
	Get(context.Context, platform.ReadTx, string) (Row, error)
	GetForUpdate(context.Context, platform.Tx, string) (Row, error)
	Put(context.Context, platform.Tx, Row, int64) (Row, error)
}

// RowSource binds an endpoint to one generated table and its row identity.
type RowSource[Row any] struct {
	table    resourceTable[Row]
	identity func(Row) (string, int64)
}

// RowResource selects a generated table and identifies its rows for the endpoint.
func RowResource[Row any](table resourceTable[Row], identity func(Row) (string, int64)) *RowSource[Row] {
	return &RowSource[Row]{table: table, identity: identity}
}

func (endpoint Endpoint[I, R, O]) loadResource(ctx context.Context, tx platform.Tx, key string) (R, int64, error) {
	var resource R
	if row := endpoint.Row; row != nil {
		var err error
		if endpoint.Claim != nil {
			resource, err = row.table.GetForUpdate(ctx, tx, key)
		} else {
			resource, err = row.table.Get(ctx, tx, key)
		}
		_, version := row.identity(resource)
		return resource, version, err
	}
	source := endpoint.Resource
	if source.Table == "" {
		return Read[R](tx, source.View, key)
	}
	if endpoint.Claim != nil {
		if err := tx.Lock(source.Table, key); err != nil {
			return resource, 0, err
		}
	}
	version, err := tx.Get(source.Table, key, &resource)
	return resource, version, err
}

func (endpoint Endpoint[I, R, O]) putResource(ctx context.Context, tx platform.Tx, key string, resource R, expected int64) (int64, error) {
	if row := endpoint.Row; row != nil {
		id, _ := row.identity(resource)
		if id != key {
			return 0, platform.FieldError{Field: endpoint.Resource.Param, Message: "the resource ID cannot change"}
		}
		stored, err := row.table.Put(ctx, tx, resource, expected)
		_, version := row.identity(stored)
		return version, err
	}
	return tx.Put(endpoint.Resource.Table, key, resource, expected)
}
