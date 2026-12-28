package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const flowFeature = "tariff-review"

func parkingFlow(id, state string, stateVersion int, expiry time.Time) platform.FlowRun {
	return platform.FlowRun{Tenant: "lisbon", ID: id, Feature: flowFeature, Region: "west", RequestKey: id,
		Principal: "ana", TraceID: "trace", State: state, StateVersion: stateVersion, StateData: []byte(`{}`), ExpiresAt: expiry}
}

func TestFlowRunStore(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	var flows postgres.Flows
	flow := parkingFlow("central", "pending", 1, time.Now().Truncate(time.Microsecond))
	run(test, database, "lisbon", func(tx platform.Tx) error { return flows.Insert(ctx, tx, flow) })
	run(test, database, "porto", func(tx platform.Tx) error {
		if got, err := flows.Lookup(ctx, tx, flow.Feature, flow.ID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("Porto lookup of Lisbon run = %q, %w, want not found", got.ID, err)
		}
		if city, err := flows.FindTenant(ctx, tx, flow.Feature, flow.Region, flow.ID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("Porto tenant lookup of Lisbon run = %q, %w, want not found", city, err)
		}
		return nil
	})
	run(test, database, platform.EveryTenant, func(tx platform.Tx) error {
		for _, key := range []struct{ feature, region, city string }{
			{flowFeature, "west", "lisbon"}, {"parking-review", "west", ""}, {flowFeature, "east", ""},
		} {
			city, err := flows.FindTenant(ctx, tx, key.feature, key.region, flow.ID)
			var wantError error
			if key.city == "" {
				wantError = platform.ErrNotFound
			}
			if city != key.city || !errors.Is(err, wantError) {
				return fmt.Errorf("FindTenant(%q, %q) = %q, %w, want %q, %s", key.feature, key.region, city, err, key.city, fmt.Sprint(wantError))
			}
		}
		return nil
	})
	run(test, database, "lisbon", func(tx platform.Tx) error {
		if got, err := flows.LockByDelivery(ctx, tx, flow.Feature, ""); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("locking an empty delivery found %q, %w", got.ID, err)
		}
		locked, err := flows.Lock(ctx, tx, flow.Feature, flow.ID)
		if err != nil || locked.Version != 1 || locked.State != "pending" || locked.RequestKey != flow.RequestKey ||
			locked.AcceptedAt.IsZero() || !locked.ExpiresAt.Equal(flow.ExpiresAt) {
			return fmt.Errorf("initial locked run = %+v, %w", locked, err)
		}
		locked.State, locked.StateVersion, locked.DeliveryID = "ready", 2, "tariff-ready"
		locked.StartedAt, locked.FinishedAt = flow.ExpiresAt, flow.ExpiresAt
		locked.Job = platform.JobRef{ID: 8, Queue: "tariff_review"}
		locked.Result, locked.CompletionHash = []byte(`true`), []byte{1, 2, 3}
		if saveError := flows.Save(ctx, tx, locked); saveError != nil {
			return saveError
		}
		got, err := flows.LockByDelivery(ctx, tx, flow.Feature, locked.DeliveryID)
		if err != nil || got.ID != flow.ID || got.Version != 2 || got.State != "ready" || got.StateVersion != 2 ||
			got.Job != locked.Job || string(got.Result) != "true" || !slices.Equal(got.CompletionHash, locked.CompletionHash) ||
			!got.StartedAt.Equal(locked.StartedAt) || !got.FinishedAt.Equal(locked.FinishedAt) {
			return fmt.Errorf("locked delivery = %+v, %w, want saved run %+v at version 2", got, err, locked)
		}
		return nil
	})
}

func TestLockGuardRowRetryLimit(test *testing.T) {
	database := postgres.New(storetest.New(test,
		`INSERT INTO public.tariffs (tenant, id, name, status, updated_at) VALUES ('lisbon', 'day', 'Day', 'active', now())`,
		`CREATE TRIGGER skip_lock BEFORE UPDATE ON public.tariffs
		 FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()`))
	ctx, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	// Suppressing the no-op update leaves the row visible on every existence check.
	err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		return (postgres.Flows{}).LockGuardRow(ctx, tx, "tariffs", "day")
	})
	if !errors.Is(err, platform.ErrRetryTransaction) {
		test.Fatalf("LockGuardRow returned %v, want ErrRetryTransaction", err)
	}
}

func TestFlowGuards(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	var flows postgres.Flows
	flow := parkingFlow("central", "pending", 1, time.Now())
	guard := platform.FlowGuard{Tenant: flow.Tenant, RowTable: "tariffs", RowID: "day-rate", RunID: flow.ID}
	run(test, database, "lisbon", func(tx platform.Tx) error {
		if err := flows.Insert(ctx, tx, flow); err != nil {
			return err
		}
		return flows.InsertGuard(ctx, tx, guard)
	})
	err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		return flows.InsertGuard(ctx, tx, guard)
	})
	if !errors.Is(err, platform.ErrConflict) {
		test.Fatalf("duplicate guard returned %v, want conflict", err)
	}
	run(test, database, "lisbon", func(tx platform.Tx) error {
		holder, err := flows.GuardRun(ctx, tx, guard.RowTable, guard.RowID)
		if err != nil || holder != flow.ID {
			return fmt.Errorf("guard holder = %q, %w, want %q", holder, err, flow.ID)
		}
		if deleted, err := flows.RemoveGuard(ctx, tx, "outer"); deleted != 0 || err != nil {
			return fmt.Errorf("RemoveGuard for another run removed %d rows, %w, want 0", deleted, err)
		}
		if deleted, err := flows.RemoveGuard(ctx, tx, flow.ID); deleted != 1 || err != nil {
			return fmt.Errorf("RemoveGuard removed %d rows, %w, want 1", deleted, err)
		}
		if deleted, err := flows.RemoveGuard(ctx, tx, flow.ID); deleted != 0 || err != nil {
			return fmt.Errorf("repeated RemoveGuard removed %d rows, %w, want 0", deleted, err)
		}
		if holder, err := flows.GuardRun(ctx, tx, guard.RowTable, guard.RowID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("removed guard holder = %q, %w, want not found", holder, err)
		}
		return nil
	})
}

func TestFlowStoreRefusesWrongKeysAndStates(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	var flows postgres.Flows
	flow := parkingFlow("central", "pending", 1, time.Now())
	run(test, database, "lisbon", func(tx platform.Tx) error {
		if err := flows.Insert(ctx, tx, flow); err != nil {
			return err
		}
		if got, err := flows.Lookup(ctx, tx, "parking-review", flow.ID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("lookup by another feature = %q, %w, want not found", got.ID, err)
		}
		if err := flows.Save(ctx, tx, parkingFlow("missing", "running", 1, time.Now())); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("saving a missing run returned %w, want not found", err)
		}
		return nil
	})
	err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		return flows.Insert(ctx, tx, parkingFlow("outer", "paused", 1, time.Now()))
	})
	if !errors.Is(err, platform.ErrRejected) {
		test.Errorf("inserting the unknown state %q returned %v, want rejected", "paused", err)
	}
}

func TestFlowLocksHoldTheRow(test *testing.T) {
	pool := storetest.New(test)
	database := postgres.New(pool)
	ctx := test.Context()
	var flows postgres.Flows
	flow := parkingFlow("central", "running", 1, time.Now())
	flow.DeliveryID = "tariff-ready"
	run(test, database, "lisbon", func(tx platform.Tx) error { return flows.Insert(ctx, tx, flow) })
	for name, lock := range map[string]func(platform.Tx) (platform.FlowRun, error){
		"Lock": func(tx platform.Tx) (platform.FlowRun, error) { return flows.Lock(ctx, tx, flow.Feature, flow.ID) },
		"LockByDelivery": func(tx platform.Tx) (platform.FlowRun, error) {
			return flows.LockByDelivery(ctx, tx, flow.Feature, flow.DeliveryID)
		},
	} {
		run(test, database, "lisbon", func(tx platform.Tx) error {
			if _, err := lock(tx); err != nil {
				return err
			}
			err := inTenant(ctx, pool, "lisbon", func(other pgx.Tx) error {
				_, err := other.Exec(ctx, "SELECT 1 FROM public.flow_runs WHERE id = $1 FOR UPDATE NOWAIT", flow.ID)
				return err
			})
			var refusal *pgconn.PgError
			if !errors.As(err, &refusal) || refusal.Code != "55P03" {
				return fmt.Errorf("a second transaction after %s got %w, want lock_not_available", name, err)
			}
			return nil
		})
	}
}

type flowQueryTrace struct{ query pgx.TraceQueryStartData }

func (trace *flowQueryTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "FROM public.flow_runs") {
		trace.query = data
	}
	return ctx
}

func (*flowQueryTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFlowOpenAndExpiredPages(test *testing.T) {
	pool := storetest.New(test)
	ctx := test.Context()
	var trace flowQueryTrace
	configuration := pool.Config()
	configuration.ConnConfig.Tracer = &trace
	traced, err := pgxpool.NewWithConfig(ctx, configuration)
	if err != nil {
		test.Fatal(err)
	}
	defer traced.Close()
	database := postgres.New(traced)
	var flows postgres.Flows
	cutoff := time.Now().Truncate(time.Microsecond)
	run(test, database, "lisbon", func(tx platform.Tx) error {
		for _, flow := range []platform.FlowRun{
			parkingFlow("running", "running", 2, cutoff),
			parkingFlow("future", "ready", 2, cutoff.Add(time.Hour)),
			parkingFlow("ready-b", "ready", 2, cutoff),
			parkingFlow("ready-a", "ready", 1, cutoff),
			parkingFlow("higher", "pending", 3, cutoff),
			parkingFlow("ended", "completed", 2, cutoff),
			parkingFlow("pending", "pending", 2, cutoff.Add(-time.Hour)),
		} {
			if err := flows.Insert(ctx, tx, flow); err != nil {
				return err
			}
		}
		open, err := flows.ListOpen(ctx, tx, flowFeature, 2, 10, nil)
		if got := flowIDs(open); err != nil || !slices.Equal(got, []string{"pending", "ready-a", "ready-b", "future", "running"}) {
			return fmt.Errorf("open runs = %v, %w", got, err)
		}
		var after *platform.FlowRun
		for _, want := range [][]string{{"pending", "ready-a"}, {"ready-b", "running"}, {}} {
			page, err := flows.ListExpired(ctx, tx, flowFeature, cutoff, 2, 2, after)
			if got := flowIDs(page); err != nil || !slices.Equal(got, want) {
				return fmt.Errorf("expired page = %v, %w, want %v", got, err, want)
			}
			if len(page) > 0 {
				after = &page[len(page)-1]
			}
		}
		return nil
	})
	if err := inTenant(ctx, pool, "lisbon", func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "EXPLAIN "+trace.query.SQL, trace.query.Args...)
		if err != nil {
			return err
		}
		plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !strings.Contains(strings.Join(plan, "\n"), "flow_runs_open") {
			return fmt.Errorf("expired page plan = %v, %w, want flow_runs_open", plan, err)
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
}

func flowIDs(runs []platform.FlowRun) []string {
	ids := make([]string, len(runs))
	for index, run := range runs {
		ids[index] = run.ID
	}
	return ids
}

func TestFlowPruneEnded(test *testing.T) {
	database := postgres.New(storetest.New(test))
	ctx := test.Context()
	var flows postgres.Flows
	cutoff := time.Now().Truncate(time.Microsecond)
	ended := parkingFlow("central", "completed", 1, cutoff)
	ended.FinishedAt = cutoff
	ready := parkingFlow("outer", "ready", 1, cutoff)
	ready.FinishedAt = cutoff
	recent := parkingFlow("riverfront", "applied", 1, cutoff)
	recent.FinishedAt = cutoff.Add(time.Hour)
	newer := parkingFlow("airport", "completed", 2, cutoff)
	newer.FinishedAt = cutoff
	replaced := parkingFlow("harbor", "failed", 1, cutoff)
	replaced.FinishedAt = cutoff
	guard := platform.FlowGuard{Tenant: ended.Tenant, RowTable: "tariffs", RowID: "day-rate", RunID: ended.ID}
	run(test, database, "lisbon", func(tx platform.Tx) error {
		for _, flow := range []platform.FlowRun{ended, ready, recent, newer, replaced} {
			if err := flows.Insert(ctx, tx, flow); err != nil {
				return err
			}
		}
		for key, record := range map[string]any{
			flowFeature + "/central":    map[string]string{"bodyJSON": `{"id":"central"}`},
			flowFeature + "/outer":      map[string]string{"bodyJSON": `{"id":"outer"}`},
			flowFeature + "/riverfront": map[string]string{"bodyJSON": `{"id":"riverfront"}`},
			flowFeature + "/airport":    map[string]string{"bodyJSON": `{"id":"airport"}`},
			flowFeature + "/harbor":     map[string]string{"bodyJSON": `{"id":"a-later-run"}`},
			"parking-review/central":    map[string]string{"bodyJSON": `{"id":"central"}`},
		} {
			if _, err := tx.Put(documents.Idempotency, key, record, platform.Absent); err != nil {
				return err
			}
		}
		if err := flows.InsertGuard(ctx, tx, guard); err != nil {
			return err
		}
		return flows.PruneEnded(ctx, tx, flowFeature, cutoff, 1)
	})
	run(test, database, "lisbon", func(tx platform.Tx) error {
		if got, err := flows.Lookup(ctx, tx, flowFeature, ended.ID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("pruned run lookup = %q, %w, want not found", got.ID, err)
		}
		if holder, err := flows.GuardRun(ctx, tx, guard.RowTable, guard.RowID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("pruned guard holder = %q, %w, want not found", holder, err)
		}
		for key, wantMissing := range map[string]bool{
			flowFeature + "/central": true, flowFeature + "/outer": false,
			flowFeature + "/riverfront": false, flowFeature + "/airport": false, flowFeature + "/harbor": false, "parking-review/central": false,
		} {
			var acceptance map[string]any
			_, err := tx.Get(documents.Idempotency, key, &acceptance)
			if wantMissing && !errors.Is(err, platform.ErrNotFound) || !wantMissing && err != nil {
				return fmt.Errorf("acceptance %q = %v, %w, want missing = %t", key, acceptance, err, wantMissing)
			}
		}
		return nil
	})
	run(test, database, platform.EveryTenant, func(tx platform.Tx) error {
		if city, err := flows.FindTenant(ctx, tx, flowFeature, ended.Region, ended.ID); !errors.Is(err, platform.ErrNotFound) {
			return fmt.Errorf("pruned run city = %q, %w, want not found", city, err)
		}
		for _, flow := range []platform.FlowRun{ready, recent, newer} {
			if city, err := flows.FindTenant(ctx, tx, flowFeature, flow.Region, flow.ID); err != nil || city != flow.Tenant {
				return fmt.Errorf("retained %s run %q city = %q, %w, want %q", flow.State, flow.ID, city, err, flow.Tenant)
			}
		}
		return nil
	})
}
