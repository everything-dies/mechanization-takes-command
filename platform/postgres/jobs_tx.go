package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

type jobArguments struct {
	Tenant   string        `json:"tenant"`
	RecordID string        `json:"recordId"`
	Timeout  time.Duration `json:"timeout,omitempty"`
}

// InsertJob stages a River job using the native transaction behind the business transaction.
func InsertJob(ctx context.Context, transaction platform.Tx, spec platform.JobSpec) (platform.JobRef, error) {
	backend, ok := relational.Open(transaction, relational.Key()).(relationalTransaction)
	if !ok {
		return platform.JobRef{}, fmt.Errorf("%w: job insertion requires a PostgreSQL transaction", platform.ErrRejected)
	}
	arguments, err := json.Marshal(jobArguments{Tenant: backend.transaction.tenant, RecordID: spec.RecordID, Timeout: spec.Timeout})
	if err != nil {
		return platform.JobRef{}, err
	}
	executor := riverpgxv5.New(nil).UnwrapExecutor(backend.transaction.native)
	job, err := executor.JobInsertFull(ctx, &riverdriver.JobInsertFullParams{
		Schema: "public", State: "available", Priority: 1,
		Kind: spec.Kind, EncodedArgs: arguments, Queue: cmp.Or(spec.Queue, "default"), MaxAttempts: cmp.Or(spec.Attempts, 25),
	})
	if err != nil {
		return platform.JobRef{}, mapError(err)
	}
	return platform.JobRef{ID: job.ID, Queue: job.Queue}, nil
}
