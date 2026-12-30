package factory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func TestFlowOnPollDoneAtomic(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
	}{{"commit", false}, {"rollback", true}} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, pool, clock := flowScheduleRuntime(t)
			runtime.featureEvents = map[string][]string{flowTestFeature: {"poll.completed"}}
			run := seedFlow(t, runtime, flowRunning, 1, `"day-rate"`, clock.Now().Add(time.Hour), false)
			run = readFlow(t, runtime, run, false)
			endpoint := flowScheduleEndpoint()
			endpoint.Poll = func(context.Context, string) (PollOutcome[int], error) {
				return PollOutcome[int]{Status: PollDone, Result: 42}, nil
			}
			endpoint.OnPollDone = func(_ context.Context, env Env, state string, result int) error {
				if state != "day-rate" || result != 42 {
					t.Fatalf("state %s result %d", state, result)
				}
				if _, err := env.Tx.Put("poll-results", "one", result, platform.Absent); err != nil {
					return err
				}
				if err := env.Publish("poll.completed", result); err != nil {
					return err
				}
				if tc.fail {
					return errors.New("reject completion")
				}
				return nil
			}
			ctx := (featureScope{name: endpoint.Name + ".poll"}).context(t.Context())
			worked, err := endpoint.pollRun(ctx, ctx, runtime, run)
			if tc.fail == (err == nil) || worked == tc.fail {
				t.Fatalf("worked %v error %v", worked, err)
			}
			saved := readFlow(t, runtime, run, false)
			var result int
			exists := readDocument(t, runtime.Deps.Store, "lisbon", "poll-results", "one", &result)
			messages := outboxMessages(t, pool, "poll.completed")
			if tc.fail {
				if saved.State != flowRunning || exists || len(messages) != 0 {
					t.Fatalf("state %s exists %v events %d", saved.State, exists, len(messages))
				}
			} else if saved.State != flowCompleted || !exists || result != 42 || len(messages) != 1 {
				t.Fatalf("state %s exists %v result %d events %d", saved.State, exists, result, len(messages))
			}
		})
	}
}

func TestFlowOnPollDoneRejectsStaleAndExpired(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		newer, expired, stale bool
	}{{"newer state", true, false, false}, {"expired", false, true, false}, {"stale version", false, false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, _, clock := flowScheduleRuntime(t)
			version := 1
			if tc.newer {
				version = 2
			}
			expiry := clock.Now().Add(time.Hour)
			if tc.expired {
				expiry = clock.Now()
			}
			run := seedFlow(t, runtime, flowRunning, version, `"day-rate"`, expiry, false)
			run = readFlow(t, runtime, run, false)
			if tc.stale {
				run.Version--
			}
			endpoint := flowScheduleEndpoint()
			called := false
			endpoint.Poll = func(context.Context, string) (PollOutcome[int], error) {
				return PollOutcome[int]{Status: PollDone}, nil
			}
			endpoint.OnPollDone = func(context.Context, Env, string, int) error { called = true; return nil }
			ctx := (featureScope{name: endpoint.Name}).context(t.Context())
			if _, err := endpoint.pollRun(ctx, ctx, runtime, run); err != nil {
				t.Fatal(err)
			}
			if called {
				t.Fatal("OnPollDone called for an expired or newer run")
			}
		})
	}
}
