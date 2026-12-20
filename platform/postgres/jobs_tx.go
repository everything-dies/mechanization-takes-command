package postgres

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/relational"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

type jobArguments struct {
	Tenant   string        `json:"tenant"`
	RecordID string        `json:"recordId"`
	Timeout  time.Duration `json:"timeout,omitempty"`
	kind     string
}

func (args jobArguments) Kind() string { return cmp.Or(args.kind, "service_contracts_work") }

var transactionalJobs = sync.OnceValues(func() (*river.Client[pgx.Tx], error) {
	return river.NewClient(riverpgxv5.New(nil), &river.Config{Schema: "public"})
})

// InsertJob stages a River job using the native transaction behind the business transaction.
func InsertJob(ctx context.Context, transaction platform.Tx, spec platform.JobSpec) (platform.JobRef, error) {
	backend, ok := relational.Open(transaction, relational.Key()).(relationalTransaction)
	if !ok {
		return platform.JobRef{}, fmt.Errorf("%w: job insertion requires a PostgreSQL transaction", platform.ErrRejected)
	}
	client, err := transactionalJobs()
	if err != nil {
		return platform.JobRef{}, err
	}
	var arguments river.JobArgs = jobArguments{Tenant: backend.transaction.tenant, RecordID: spec.RecordID, Timeout: spec.Timeout, kind: spec.Kind}
	if spec.Kind == outboxDeliveryKind {
		arguments = outboxJobArguments{DeliveryID: spec.RecordID}
	}
	result, err := client.InsertTx(ctx, backend.transaction.native, arguments, &river.InsertOpts{
		Queue: spec.Queue, MaxAttempts: spec.Attempts, Priority: 1,
	})
	if err != nil {
		return platform.JobRef{}, mapError(err)
	}
	return platform.JobRef{ID: result.Job.ID, Queue: result.Job.Queue}, nil
}
