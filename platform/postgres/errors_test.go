package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestSQLStateMapping(test *testing.T) {
	for _, scenario := range []struct {
		code string
		want error
	}{
		{"23503", platform.ErrRejected},
		{"23514", platform.ErrRejected},
		{"23502", platform.ErrRejected},
		{"23505", platform.ErrConflict},
		{"SC409", platform.ErrGuarded},
		{"25006", platform.ErrRejected},
		{"40001", platform.ErrRetryTransaction},
		{"40P01", platform.ErrRetryTransaction},
		{"57014", platform.ErrTimeout},
		{"08006", platform.ErrUnavailable},
		{"57P01", platform.ErrUnavailable},
		{"57P02", platform.ErrUnavailable},
		{"57P03", platform.ErrUnavailable},
	} {
		test.Run(scenario.code, func(test *testing.T) {
			original := &pgconn.PgError{Code: scenario.code}
			if err := mapError(original); !errors.Is(err, scenario.want) || !errors.Is(err, original) {
				test.Fatalf("mapped error = %v, want %v wrapping SQLSTATE %s", err, scenario.want, scenario.code)
			}
		})
	}
}

func TestGuardErrorIsNotVersionConflict(test *testing.T) {
	if err := mapError(&pgconn.PgError{Code: "SC409"}); !errors.Is(err, platform.ErrGuarded) || errors.Is(err, platform.ErrConflict) {
		test.Fatalf("mapped SC409 = %v, want ErrGuarded without ErrConflict", err)
	}
}

func TestConnectionAndContextErrorMapping(test *testing.T) {
	for _, scenario := range []struct {
		original error
		want     error
	}{
		{context.Canceled, platform.ErrTimeout},
		{context.DeadlineExceeded, platform.ErrTimeout},
		{&pgconn.ConnectError{Config: &pgconn.Config{}}, platform.ErrUnavailable},
	} {
		if err := mapError(scenario.original); !errors.Is(err, scenario.want) || !errors.Is(err, scenario.original) {
			test.Fatalf("mapped error = %v, want %v", err, scenario.want)
		}
	}
}
