package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

const v1RollingSchema = `-- +goose Up
SET LOCAL ROLE service_contracts_owner;

CREATE TABLE public.v1_items (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id bigint NOT NULL GENERATED ALWAYS AS IDENTITY,
    data text NOT NULL,
    PRIMARY KEY (tenant, id)
);

SELECT public.tenant_table('public.v1_items');
RESET ROLE;

-- +goose Down
DROP TABLE public.v1_items;
`

const v2RollingSchema = `-- +goose Up
SET LOCAL ROLE service_contracts_owner;

ALTER TABLE public.v1_items ADD COLUMN new_nullable text;
ALTER TABLE public.v1_items ADD COLUMN new_defaulted text NOT NULL DEFAULT 'def';

CREATE TABLE public.v2_items (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true),
    id bigint NOT NULL GENERATED ALWAYS AS IDENTITY,
    data text NOT NULL,
    PRIMARY KEY (tenant, id)
);

SELECT public.tenant_table('public.v2_items');
RESET ROLE;

-- +goose Down
DROP TABLE public.v2_items;
ALTER TABLE public.v1_items DROP COLUMN new_defaulted;
ALTER TABLE public.v1_items DROP COLUMN new_nullable;
`

func inTenantRun(ctx context.Context, pool *pgxpool.Pool, tenant string, work func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT set_config('app.tenant', $1, true)", tenant); err != nil {
			return err
		}
		return work(transaction)
	})
}

func verifyStartupRLS(ctx context.Context, pool *pgxpool.Pool) error {
	svc, err := factory.Build(platform.Dependencies{Store: postgres.New(pool)})
	if err != nil {
		return err
	}
	if err := svc.Start(ctx); err != nil {
		return err
	}
	return svc.Stop(ctx)
}

func TestRollingUpgradeExpandContractSoak(t *testing.T) {
	baseCtx := t.Context()
	soakCtx, cancelAll := context.WithCancel(baseCtx)
	defer cancelAll()

	appPool := storetest.New(t)
	adminPool := storetest.Admin(t, appPool)

	// storetest.New pre-applies testconsumer migrations (through version 43), so
	// version the synthetic expand-and-contract migrations strictly above that.
	v1FS := fstest.MapFS{"00101_v1_items.sql": {Data: []byte(v1RollingSchema)}}
	v2FS := fstest.MapFS{
		"00101_v1_items.sql": {Data: []byte(v1RollingSchema)},
		"00102_v2_items.sql": {Data: []byte(v2RollingSchema)},
	}

	if err := postgres.Migrate(baseCtx, adminPool, v1FS); err != nil {
		t.Fatalf("v1 migration failed: %v", err)
	}
	if err := verifyStartupRLS(baseCtx, appPool); err != nil {
		t.Fatalf("startup RLS verification failed on v1: %v", err)
	}

	var totalV1, totalV2 atomic.Int64
	var outboxV1, outboxV2 atomic.Int64

	runWorker := func(workerCtx context.Context, version int, tenant string) error {
		for {
			select {
			case <-workerCtx.Done():
				return nil
			default:
			}
			err := inTenantRun(workerCtx, appPool, tenant, func(tx pgx.Tx) error {
				if version == 1 {
					if _, err := tx.Exec(workerCtx, "INSERT INTO public.v1_items (tenant, data) VALUES ($1, $2)", tenant, "v1-data"); err != nil {
						return err
					}
					if _, err := tx.Exec(workerCtx, "INSERT INTO public.outbox_messages (id, topic, body, trace_id, attempt, region, body_bytes) VALUES ($1, $2, $3, $4, $5, $6, $7)",
						fmt.Sprintf("v1-%s-%d", tenant, outboxV1.Add(1)), "v1-topic", "{}", "trace", 0, "reg", []byte("{}")); err != nil {
						return err
					}
				} else {
					if _, err := tx.Exec(workerCtx, "INSERT INTO public.v2_items (tenant, data) VALUES ($1, $2)", tenant, "v2-data"); err != nil {
						return err
					}
					if _, err := tx.Exec(workerCtx, "INSERT INTO public.v1_items (tenant, data, new_defaulted) VALUES ($1, $2, $3)", tenant, "v2-data-v1", "custom"); err != nil {
						return err
					}
					if _, err := tx.Exec(workerCtx, "INSERT INTO public.outbox_messages (id, topic, body, trace_id, attempt, region, body_bytes) VALUES ($1, $2, $3, $4, $5, $6, $7)",
						fmt.Sprintf("v2-%s-%d", tenant, outboxV2.Add(1)), "v2-topic", "{}", "trace", 0, "reg", []byte("{}")); err != nil {
						return err
					}
				}

				otherTenant := "tenant-b"
				if tenant == "tenant-b" {
					otherTenant = "tenant-a"
				}
				var leaked int
				if err := tx.QueryRow(workerCtx, "SELECT count(*) FROM public.v1_items WHERE tenant = $1", otherTenant).Scan(&leaked); err != nil {
					return err
				}
				if leaked != 0 {
					return fmt.Errorf("RLS leak in v1_items for %s accessing %s", tenant, otherTenant)
				}
				if version == 2 {
					if err := tx.QueryRow(workerCtx, "SELECT count(*) FROM public.v2_items WHERE tenant = $1", otherTenant).Scan(&leaked); err != nil {
						return err
					}
					if leaked != 0 {
						return fmt.Errorf("RLS leak in v2_items for %s accessing %s", tenant, otherTenant)
					}
				}
				return nil
			})
			if err != nil {
				if workerCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
					break
				}
				return fmt.Errorf("transaction error (v%d, %s): %w", version, tenant, err)
			}
			if version == 1 {
				totalV1.Add(1)
			} else {
				totalV2.Add(1)
			}
		}
		return nil
	}

	g, groupCtx := errgroup.WithContext(soakCtx)
	v1Ctx, cancelV1 := context.WithCancel(groupCtx)
	defer cancelV1()

	g.Go(func() error { return runWorker(v1Ctx, 1, "tenant-a") })
	g.Go(func() error { return runWorker(v1Ctx, 1, "tenant-b") })

	// Phase 1: v1 traffic running before expand migration.
	time.Sleep(150 * time.Millisecond)

	// Phase 2: apply expand migration while v1 traffic is actively writing.
	if err := postgres.Migrate(baseCtx, adminPool, v2FS); err != nil {
		t.Fatalf("v2 expand migration failed under live traffic: %v", err)
	}
	if err := verifyStartupRLS(baseCtx, appPool); err != nil {
		t.Fatalf("startup RLS verification failed on v2: %v", err)
	}

	// Phase 3: v1 and v2 coexist concurrently against the expanded schema.
	g.Go(func() error { return runWorker(groupCtx, 2, "tenant-a") })
	g.Go(func() error { return runWorker(groupCtx, 2, "tenant-b") })
	time.Sleep(150 * time.Millisecond)

	// Phase 4: drain v1 while v2 continues serving.
	cancelV1()
	time.Sleep(150 * time.Millisecond)

	cancelAll()
	if err := g.Wait(); err != nil {
		t.Fatalf("rolling-upgrade workers failed: %v", err)
	}

	v1Count := totalV1.Load()
	v2Count := totalV2.Load()
	if v1Count == 0 || v2Count == 0 {
		t.Fatalf("workers did not make progress: v1=%d v2=%d", v1Count, v2Count)
	}

	var rowsV1A, rowsV2A, outboxA int64
	if err := inTenantRun(baseCtx, appPool, "tenant-a", func(tx pgx.Tx) error {
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.v1_items").Scan(&rowsV1A); err != nil {
			return err
		}
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.v2_items").Scan(&rowsV2A); err != nil {
			return err
		}
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.outbox_messages").Scan(&outboxA); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("read final tenant-a counts failed: %v", err)
	}

	var rowsV1B, rowsV2B, outboxB int64
	if err := inTenantRun(baseCtx, appPool, "tenant-b", func(tx pgx.Tx) error {
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.v1_items").Scan(&rowsV1B); err != nil {
			return err
		}
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.v2_items").Scan(&rowsV2B); err != nil {
			return err
		}
		if err := tx.QueryRow(baseCtx, "SELECT count(*) FROM public.outbox_messages").Scan(&outboxB); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("read final tenant-b counts failed: %v", err)
	}

	// Context cancellation during shutdown can occur after PostgreSQL commits a
	// transaction but before the client observes the COMMIT reply, so committed
	// rows must be at least the acknowledged count and must match outbox 1:1.
	totalRowsV1 := rowsV1A + rowsV1B
	totalRowsV2 := rowsV2A + rowsV2B
	totalOutbox := outboxA + outboxB
	if totalRowsV1 < v1Count+v2Count {
		t.Fatalf("v1_items lost committed rows: got %d, want >= %d", totalRowsV1, v1Count+v2Count)
	}
	if totalRowsV2 < v2Count {
		t.Fatalf("v2_items lost committed rows: got %d, want >= %d", totalRowsV2, v2Count)
	}
	if totalOutbox != totalRowsV1 {
		t.Fatalf("outbox/business atomicity mismatch: outbox=%d v1_items=%d", totalOutbox, totalRowsV1)
	}

	t.Logf("rolling upgrade soak passed: v1_commits=%d v2_commits=%d tenant_a=(v1:%d,v2:%d,outbox:%d) tenant_b=(v1:%d,v2:%d,outbox:%d)",
		v1Count, v2Count, rowsV1A, rowsV2A, outboxA, rowsV1B, rowsV2B, outboxB)
}
