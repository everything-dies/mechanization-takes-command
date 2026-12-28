package factory

import (
	"context"
	"errors"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// FlowAccess binds flow operations to a contract's city transaction.
type FlowAccess struct {
	tx *traced
}

// Flows returns access to flow history and guard ownership in this transaction.
func (env Env) Flows() FlowAccess {
	tx, ok := env.Tx.(*traced)
	if !ok || !validTenant(tx.tenant) || tx.tenant != env.Caller.Tenant {
		return FlowAccess{}
	}
	return FlowAccess{tx: tx}
}

func (access FlowAccess) store() (platform.Flows, error) {
	if access.tx == nil {
		return nil, platform.ErrRejected
	}
	flows := access.tx.runtime.Deps.Flows
	if flows == nil {
		return nil, platform.ErrUnavailable
	}
	return flows, nil
}

// Lookup returns a run's lifecycle fields in the current city.
func (access FlowAccess) Lookup(ctx context.Context, feature, id string) (platform.FlowRunSummary, error) {
	flows, err := access.store()
	if err != nil {
		return platform.FlowRunSummary{}, err
	}
	run, err := flows.Lookup(ctx, access.tx, feature, id)
	if err != nil {
		return platform.FlowRunSummary{}, err
	}
	return run.Summary(), nil
}

// List returns one page of run summaries in ascending ID order.
func (access FlowAccess) List(ctx context.Context, feature string, filter platform.FlowRunFilter) ([]platform.FlowRunSummary, error) {
	flows, err := access.store()
	if err != nil {
		return nil, err
	}
	history, ok := flows.(platform.FlowHistory)
	if !ok {
		return nil, platform.ErrUnavailable
	}
	return history.List(ctx, access.tx, feature, filter)
}

// IsGuarded reports whether an open run holds the row in this city.
func (access FlowAccess) IsGuarded(ctx context.Context, table, rowID string) (bool, error) {
	flows, err := access.store()
	if err != nil {
		return false, err
	}
	_, err = flows.GuardRun(ctx, access.tx, strings.ReplaceAll(table, "-", "_"), rowID)
	if errors.Is(err, platform.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Retire removes a terminal run and its stored acceptance in the current write transaction.
func (access FlowAccess) Retire(ctx context.Context, feature, id string) error {
	flows, err := access.store()
	if err != nil {
		return err
	}
	scope, _ := access.tx.ctx.Value(featureScopeKey{}).(featureScope)
	if scope.readOnly {
		return platform.ErrRejected
	}
	history, ok := flows.(platform.FlowHistory)
	if !ok {
		return platform.ErrUnavailable
	}
	if err := history.Retire(ctx, access.tx, feature, id); err != nil {
		return err
	}
	access.tx.wroteBusiness.Store(true)
	return nil
}
