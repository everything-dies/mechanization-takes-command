package postgres

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

const outboxDeliveryKind = "outbox_delivery"

type outboxJobArguments struct {
	DeliveryID string `json:"deliveryId"`
}

func (outboxJobArguments) Kind() string { return outboxDeliveryKind }

var _ platform.OutboxTx = (*transaction)(nil)

func (transaction *transaction) InsertDelivery(ctx context.Context, delivery platform.Delivery, attempts int) error {
	// Reserve the job ID first so the delivery always has a job reference.
	job, err := InsertJob(ctx, transaction, platform.JobSpec{
		Kind: outboxDeliveryKind, Queue: outboxDeliveryKind, RecordID: delivery.ID, Attempts: attempts,
	})
	if err != nil {
		return err
	}
	_, err = transaction.native.Exec(ctx, `
		INSERT INTO public.outbox_deliveries (id, message_id, sink, replay_number, job_id)
		VALUES ($1, $2, $3, $4, $5)`,
		delivery.ID, delivery.MessageID, delivery.Sink, delivery.Replay, job.ID)
	return mapError(err)
}
