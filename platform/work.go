package platform

import (
	"context"
	"encoding/json"
	"time"
)

// JobRef identifies a durable job.
type JobRef struct {
	ID    int64
	Queue string
}

// JobSpec describes a durable job linked to a service record.
type JobSpec struct {
	Kind     string
	Queue    string
	RecordID string
	Attempts int
	Timeout  time.Duration
}

// JobState is the queue's record of an attempt and its final outcome.
type JobState struct {
	State       string
	Attempts    int
	MaxAttempts int
	AttemptedAt time.Time
	FinalizedAt time.Time
}

// Waiting reports whether the job is queued, including a delayed retry.
func (state JobState) Waiting() bool {
	switch state.State {
	case "available", "pending", "retryable", "scheduled":
		return true
	default:
		return false
	}
}

// Jobs manages durable jobs in the business transaction and runs their workers.
type Jobs interface {
	Insert(ctx context.Context, tx Tx, spec JobSpec) (JobRef, error)
	State(ctx context.Context, tx Tx, ref JobRef) (JobState, error)
	// FenceAttempt locks the running attempt until the transaction ends without completing the job.
	FenceAttempt(ctx context.Context, tx Tx, ref JobRef, attempt int) error
	Complete(ctx context.Context, tx Tx, ref JobRef) error
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// TrackedJobs registers a feature's worker before the job adapter starts.
type TrackedJobs interface {
	Jobs
	RegisterTracked(queue string, workers int, timeout time.Duration, work func(ctx context.Context, job JobRef, tenant, recordID string, attempt int) error, prune func(context.Context) error) error
}

// TrackedJobKind is shared by tracked processes and flows, which have separate queues.
const TrackedJobKind = "tracked_process"

// Operation is the internal record of an accepted background operation.
type Operation struct {
	ID          string
	Feature     string
	Region      string
	Tenant      string
	Principal   string
	TraceID     string
	Input       []byte
	Result      json.RawMessage
	Job         JobRef
	State       string
	Attempts    int
	AcceptedAt  time.Time
	StartedAt   time.Time
	FinishedAt  time.Time
	FailureCode string
}

// Operations persists tracked operations in a scoped transaction.
type Operations interface {
	Accept(ctx context.Context, tx Tx, operation Operation, waiting int) error
	Lookup(ctx context.Context, tx Tx, feature string, operationID string) (Operation, error)
	Lock(ctx context.Context, tx Tx, feature string, operationID string) (Operation, error)
	Save(ctx context.Context, tx Tx, operation Operation) error
	PruneExpired(ctx context.Context, store Store, region, feature string, cutoff time.Time) error
}

// Status is the public JSON envelope for tracked work and flows.
type Status struct {
	ID         string          `json:"id"`
	State      string          `json:"state"`
	AcceptedAt time.Time       `json:"acceptedAt"`
	StartedAt  *time.Time      `json:"startedAt,omitempty"`
	FinishedAt *time.Time      `json:"finishedAt,omitempty"`
	Error      *StatusError    `json:"error,omitempty"`
	ExpiresAt  *time.Time      `json:"expiresAt,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
}

// StatusError exposes a safe failure code to the caller.
type StatusError struct {
	Code string `json:"code"`
}
