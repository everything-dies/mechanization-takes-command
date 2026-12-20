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

func (endpoint Endpoint[I, R, O]) updateResource(ctx context.Context, env Env, key string, resource R, input I, expected int64) (O, int64, error) {
	var output O
	var before map[string]any
	if endpoint.Row != nil {
		var err error
		before, err = endpoint.AuditSettings.snapshot(resource)
		if err != nil {
			return output, 0, err
		}
	}
	change := endpoint.Apply
	if change == nil {
		change = endpoint.Claim
		if endpoint.Row == nil {
			expected = platform.Any
		}
	}
	next, output, err := change(ctx, env, resource, input)
	if err != nil {
		return output, 0, err
	}
	if row := endpoint.Row; row != nil {
		id, _ := row.identity(next)
		if id != key {
			return output, 0, platform.FieldError{Field: endpoint.Resource.Param, Message: "the resource ID cannot change"}
		}
		stored, writeError := row.table.Put(ctx, env.Tx, next, expected)
		if writeError != nil {
			return output, 0, endpoint.stale(writeError)
		}
		_, version := row.identity(stored)
		after, snapshotError := endpoint.AuditSettings.snapshot(stored)
		if snapshotError != nil {
			return output, 0, snapshotError
		}
		return output, version, endpoint.AuditSettings.record(env, endpoint.Name, Change{Subject: endpoint.Resource.Row + "/" + key}, before, after)
	}
	version, err := env.Tx.Put(endpoint.Resource.Table, key, next, expected)
	if err != nil {
		return output, 0, endpoint.stale(err)
	}
	return output, version, endpoint.recordAudit(env, input, output)
}
