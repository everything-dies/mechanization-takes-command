package postgres

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func (transaction *transaction) AdvanceConsumerStamp(consumer, key string, at time.Time) (bool, error) {
	var advanced bool
	err := transaction.native.QueryRow(transaction.ctx, `
		INSERT INTO public.consumer_stamps (consumer, key, stamped_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (tenant, consumer, key) DO UPDATE
		SET stamped_at = EXCLUDED.stamped_at
		WHERE consumer_stamps.stamped_at < EXCLUDED.stamped_at
		RETURNING true`, consumer, key, at).Scan(&advanced)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return advanced, mapError(err)
}
