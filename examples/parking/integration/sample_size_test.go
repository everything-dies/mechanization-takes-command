package integration_test

import (
	"errors"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPilotSampleSizeIsPositive(test *testing.T) {
	admin := storetest.Admin(test, storetest.New(test, `INSERT INTO public.price_pilots (tenant, id, starts_at, ends_at, status)
		VALUES ('lisbon', 'central', '2026-12-01T10:00Z', '2026-12-01T12:00Z', 'scheduled')`))
	_, err := admin.Exec(test.Context(), "UPDATE public.price_pilots SET sample_size = 0")
	var refused *pgconn.PgError
	if !errors.As(err, &refused) || refused.Code != "23514" {
		test.Errorf("sample size 0 = %v, want a check violation", err)
	}
}
