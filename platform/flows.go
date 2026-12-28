package platform

import (
	"context"
	"encoding/json"
	"time"
)

// FlowRun is the durable state of a flow.
type FlowRun struct {
	Tenant         string
	ID             string
	Version        int64
	Feature        string
	Region         string
	RequestKey     string
	Principal      string
	Partner        string
	TraceID        string
	Job            JobRef
	State          string
	StateVersion   int
	StateData      json.RawMessage
	Result         json.RawMessage
	FailureCode    string
	CompletionHash []byte
	DeliveryID     string
	AcceptedAt     time.Time
	StartedAt      time.Time
	FinishedAt     time.Time
	ExpiresAt      time.Time
	UpdatedAt      time.Time
}

// FlowRunSummary exposes lifecycle data without the stored state, result or caller details.
type FlowRunSummary struct {
	ID          string    `json:"id"`
	Feature     string    `json:"feature"`
	State       string    `json:"state"`
	FailureCode string    `json:"failureCode,omitempty"`
	AcceptedAt  time.Time `json:"acceptedAt"`
	StartedAt   time.Time `json:"startedAt,omitzero"`
	FinishedAt  time.Time `json:"finishedAt,omitzero"`
	ExpiresAt   time.Time `json:"expiresAt"`
}

// Summary returns the public lifecycle fields of the run.
func (run FlowRun) Summary() FlowRunSummary {
	return FlowRunSummary{
		ID: run.ID, Feature: run.Feature, State: run.State, FailureCode: run.FailureCode,
		AcceptedAt: run.AcceptedAt, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt, ExpiresAt: run.ExpiresAt,
	}
}

// FlowRunFilter selects a page in ascending ID order, optionally restricted to one state.
type FlowRunFilter struct {
	State   string
	AfterID string
	Limit   int
}

// FlowHistory extends a flow store with tenant-scoped listing and terminal run removal.
type FlowHistory interface {
	List(ctx context.Context, tx Tx, feature string, filter FlowRunFilter) ([]FlowRunSummary, error)
	Retire(ctx context.Context, tx Tx, feature, id string) error
}

// FlowGuard associates a protected row with the flow that holds it.
type FlowGuard struct {
	Tenant    string
	RowTable  string
	RowID     string
	RunID     string
	CreatedAt time.Time
}

// Flows persists runs and guards in a city transaction. FindTenant also supports a regional read.
type Flows interface {
	Insert(ctx context.Context, tx Tx, run FlowRun) error
	Lookup(ctx context.Context, tx Tx, feature, id string) (FlowRun, error)
	Lock(ctx context.Context, tx Tx, feature, id string) (FlowRun, error)
	LockByDelivery(ctx context.Context, tx Tx, feature, deliveryID string) (FlowRun, error)
	Save(ctx context.Context, tx Tx, run FlowRun) error
	FindTenant(ctx context.Context, tx Tx, feature, region, id string) (string, error)
	// LockGuardRow locks and versions the protected row without changing its values.
	LockGuardRow(ctx context.Context, tx Tx, rowTable, rowID string) error
	InsertGuard(ctx context.Context, tx Tx, guard FlowGuard) error
	GuardRun(ctx context.Context, tx Tx, rowTable, rowID string) (string, error)
	// RemoveGuard removes the guard of a run. A run without a guard gives zero and no error.
	RemoveGuard(ctx context.Context, tx Tx, runID string) (int64, error)
	// Pages are ordered by state, expiry and ID. Pass the last run as after, or nil for the first page.
	ListOpen(ctx context.Context, tx Tx, feature string, stateVersion, limit int, after *FlowRun) ([]FlowRun, error)
	ListExpired(ctx context.Context, tx Tx, feature string, cutoff time.Time, stateVersion, limit int, after *FlowRun) ([]FlowRun, error)
	// PruneEnded removes the runs that ended at or before the cutoff, with their city mappings and stored answers.
	PruneEnded(ctx context.Context, tx Tx, feature string, cutoff time.Time, stateVersion int) error
}
