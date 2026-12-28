package factory

import (
	"errors"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

type unusedReplayTx struct {
	platform.Tx
	platform.ReplayTx
}

func TestReplayEnforcesBatchLimitBeforeStoreAccess(test *testing.T) {
	tx := &traced{tenant: "lisbon", raw: unusedReplayTx{}}
	env := Env{Tx: tx, Caller: platform.Identity{Tenant: "lisbon"}, replay: &replayScope{
		ReplaySettings: ReplaySettings{Sink: "loyalty-rules", MaxItems: 1, Attempts: 8},
		change:         Change{Detail: map[string]any{"reason": "recipient requested a resend"}},
	}}
	if err := env.Replay([]string{"first", "second"}); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("oversized replay = %v, want refusal before accessing the outbox", err)
	}
	if !errors.Is(tx.firstStageError, platform.ErrRejected) {
		test.Fatalf("commit error = %v, want rollback even if Process ignores the refusal", tx.firstStageError)
	}
}

func TestReplayMaxAgeWithPostgres(test *testing.T) {
	clock := fake.NewClock()
	now := clock.Now()
	pool := storetest.New(test, `INSERT INTO public.outbox_messages (tenant, id, topic, body, trace_id, attempt, region) VALUES
 ('lisbon', 'old-event', 'changed', '{}', 'trace', 0, 'eu-central'),
 ('lisbon', 'new-event', 'changed', '{}', 'trace', 0, 'eu-central')`,
		`INSERT INTO public.outbox_deliveries (tenant, id, message_id, sink, job_id, created_at) VALUES
 ('lisbon', 'old', 'old-event', 'events', 101, '2026-12-01T12:00:00Z'),
 ('lisbon', 'new', 'new-event', 'events', 102, '2026-12-10T11:00:00Z')`)
	runtime := New(platform.Dependencies{Store: postgres.New(pool), Clock: clock, Deployment: platform.Deployment{Region: "eu-central"}})
	replay := func(id string) error {
		return runtime.transaction(test.Context(), "lisbon", func(tx *traced) error {
			env := Env{Tx: tx, Clock: clock, Caller: platform.Identity{Tenant: "lisbon"}, replay: &replayScope{
				ReplaySettings: ReplaySettings{Sink: "events", MaxItems: 1, MaxAge: 24 * time.Hour, Attempts: 2},
				change:         Change{Detail: map[string]any{"reason": "resend"}},
			}}
			return env.Replay([]string{id})
		})
	}
	if err := replay("old"); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("old delivery: %v", err)
	}
	if err := replay("new"); err != nil {
		test.Fatalf("new delivery at %s: %v", now, err)
	}
	var count int
	if err := storetest.Admin(test, pool).QueryRow(test.Context(), "SELECT count(*) FROM public.outbox_deliveries WHERE replay_number > 0 AND message_id = 'new-event'").Scan(&count); err != nil || count != 1 {
		test.Fatalf("new replay count = %d: %v", count, err)
	}
}
