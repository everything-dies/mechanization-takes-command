package factory

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
)

const (
	mPending = iota
	mRunning
	mReady
	mCompleted
	mApplied
	mDiscarded
	mFailed
	mTimedOut
)

type flowModelState struct {
	state        uint8
	guardHeld    bool
	expired      bool
	stateVersion uint8 // 1 or 2 (buildVersion is 1)
	invalidState bool
}

type flowModelStep struct {
	name string
	next flowModelState
}

func flowModelSteps(s flowModelState) []flowModelStep {
	var steps []flowModelStep
	add := func(name string, n flowModelState) {
		steps = append(steps, flowModelStep{name, n})
	}

	if !s.expired {
		n := s
		n.expired = true
		add("expire_clock", n)
	}
	if !s.invalidState {
		n := s
		n.invalidState = true
		add("corrupt_data", n)
	}
	if s.stateVersion == 1 {
		n := s
		n.stateVersion = 2
		add("future_version", n)
	}

	triggers := []string{
		"dispatched", "dispatch_failed", "completed", "completed_for_review",
		"outside_failure", "expired", "applied", "discarded",
	}

	for _, trigger := range triggers {
		n := s
		if s.stateVersion > 1 {
			// VersionGuardRejectsNewer: state unchanged
			add(trigger, n)
			continue
		}

		if trigger == "expired" && !s.expired {
			continue
		}

		// Fire logic from fireFlow
		outcomeExpired := false
		if s.expired {
			switch trigger {
			case "dispatched", "dispatch_failed":
				if s.state == mPending {
					outcomeExpired = true
				}
			case "applied", "discarded":
				if s.state == mReady {
					outcomeExpired = true
				}
			case "completed", "completed_for_review", "outside_failure":
				if s.state == mPending || s.state == mRunning || s.state == mReady {
					outcomeExpired = true
				}
			}
		}

		event := trigger
		if outcomeExpired {
			event = "expired"
		}

		if event == "expired" && s.state <= mReady {
			n.state = mTimedOut
			n.guardHeld = false
			add(trigger, n)
			continue
		} else if event == "expired" {
			add(trigger, n)
			continue
		}

		if s.invalidState && s.state <= mReady {
			n.state = mFailed
			n.guardHeld = false
			add(trigger, n)
			continue
		} else if s.invalidState {
			add(trigger, n)
			continue
		}

		switch event {
		case "dispatched":
			if s.state == mPending {
				n.state = mRunning
			}
		case "dispatch_failed":
			if s.state == mPending {
				n.state = mFailed
				n.guardHeld = false
			}
		case "completed":
			if s.state == mPending || s.state == mRunning {
				n.state = mCompleted
				n.guardHeld = false
			}
		case "completed_for_review":
			if s.state == mPending || s.state == mRunning {
				n.state = mReady
			}
		case "outside_failure":
			if s.state == mPending || s.state == mRunning || (s.state == mReady && s.invalidState) {
				n.state = mFailed
				n.guardHeld = false
			}
		case "applied":
			if s.state == mReady {
				n.state = mApplied
				n.guardHeld = false
			}
		case "discarded":
			if s.state == mReady {
				n.state = mDiscarded
				n.guardHeld = false
			}
		}
		add(trigger, n)
	}
	return steps
}

func checkFlowModel(s flowModelState) error {
	if s.state > mTimedOut {
		return fmt.Errorf("TypeOK failed: invalid state %d", s.state)
	}
	if s.stateVersion < 1 || s.stateVersion > 2 {
		return fmt.Errorf("TypeOK failed: invalid stateVersion %d", s.stateVersion)
	}
	isTerminal := s.state >= mCompleted
	if isTerminal && s.guardHeld {
		return fmt.Errorf("GuardReleasedOnTerminal failed: %+v", s)
	}
	if !isTerminal && !s.guardHeld {
		return fmt.Errorf("GuardHeldWhileActive failed: %+v", s)
	}
	return nil
}

func TestDurableFlowExhaustiveModel(t *testing.T) {
	states := []flowModelState{{state: mPending, guardHeld: true, stateVersion: 1}}
	index := map[flowModelState]int{states[0]: 0}
	reverse := [][]int{nil}
	transitions := 0

	for i := 0; i < len(states); i++ {
		s := states[i]
		if err := checkFlowModel(s); err != nil {
			t.Fatal(err)
		}
		for _, step := range flowModelSteps(s) {
			// VersionGuardRejectsNewer check
			if s.stateVersion > 1 && step.name != "expire_clock" && step.name != "corrupt_data" && step.name != "future_version" && step.next != s {
				t.Fatalf("VersionGuardRejectsNewer failed: state mutated from %+v via %s", s, step.name)
			}
			// DecodeFailureForcesFailed check
			if s.invalidState && s.state <= mReady && step.next.state > mReady && step.next.state != mFailed && step.next.state != mTimedOut {
				t.Fatalf("DecodeFailureForcesFailed failed: decoded from invalid state %+v via %s to %d", s, step.name, step.next.state)
			}
			// TerminalAbsorbing check
			if s.state >= mCompleted && step.next.state != s.state {
				t.Fatalf("TerminalAbsorbing failed: terminal state mutated %+v via %s to %+v", s, step.name, step.next)
			}

			transitions++
			j, ok := index[step.next]
			if !ok {
				j = len(states)
				index[step.next] = j
				states = append(states, step.next)
				reverse = append(reverse, nil)
			}
			reverse[j] = append(reverse[j], i)
		}
	}

	// Reverse reachability: every non-terminal state can reach a terminal state.
	seen := make([]bool, len(states))
	queue := []int{}
	for i, s := range states {
		if s.state >= mCompleted {
			seen[i] = true
			queue = append(queue, i)
		}
	}
	for i := 0; i < len(queue); i++ {
		for _, prev := range reverse[queue[i]] {
			if !seen[prev] {
				seen[prev] = true
				queue = append(queue, prev)
			}
		}
	}
	for i, s := range states {
		if !seen[i] && s.stateVersion == 1 { // Future versions are absorbing/stuck by design in this model unless rolled back
			t.Fatalf("state cannot reach terminal: %+v", s)
		}
	}

	t.Logf("reachable states: %d; transitions: %d", len(states), transitions)
}

func TestDurableFlowTraceValidation(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		startState uint8
		triggers   []string
		corruptAt  int     // index of trigger to corrupt JSON data
		expireAt   int     // index of trigger to advance clock past expiry
		newerVerAt int     // index of trigger to inject newer version in DB
		wants      []uint8 // expected model states after each trigger
	}{
		{
			name:       "pending -> running -> completed",
			startState: mPending,
			triggers:   []string{"dispatched", "completed"},
			corruptAt:  -1, expireAt: -1, newerVerAt: -1,
			wants: []uint8{mRunning, mCompleted},
		},
		{
			name:       "pending -> running -> ready -> applied",
			startState: mPending,
			triggers:   []string{"dispatched", "completed_for_review", "applied"},
			corruptAt:  -1, expireAt: -1, newerVerAt: -1,
			wants: []uint8{mRunning, mReady, mApplied},
		},
		{
			name:       "pending -> running -> ready -> discarded",
			startState: mPending,
			triggers:   []string{"dispatched", "completed_for_review", "discarded"},
			corruptAt:  -1, expireAt: -1, newerVerAt: -1,
			wants: []uint8{mRunning, mReady, mDiscarded},
		},
		{
			name:       "expiry dominance: applied on expired ready becomes timed_out",
			startState: mPending,
			triggers:   []string{"dispatched", "completed_for_review", "applied"},
			corruptAt:  -1, expireAt: 2, newerVerAt: -1,
			wants: []uint8{mRunning, mReady, mTimedOut},
		},
		{
			name:       "corrupted StateData JSON on applied transitions to failed",
			startState: mPending,
			triggers:   []string{"dispatched", "completed_for_review", "applied"},
			corruptAt:  2, expireAt: -1, newerVerAt: -1,
			wants: []uint8{mRunning, mReady, mFailed},
		},
		{
			name:       "newer version rejected",
			startState: mPending,
			triggers:   []string{"dispatched", "completed_for_review", "applied"},
			corruptAt:  -1, expireAt: -1, newerVerAt: 2,
			wants: []uint8{mRunning, mReady, mReady}, // applied is rejected, state remains ready
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			clock := fake.NewClock()
			deps := platform.Dependencies{Store: newPostgresStore(t), Flows: postgres.Flows{}, Clock: clock}
			runtime := New(deps)

			// Start with pending flow
			run := seedFlow(t, runtime, flowPending, 1, `"state"`, clock.Now().Add(time.Hour), true)

			// Our expected model state
			model := flowModelState{state: scenario.startState, guardHeld: true, stateVersion: 1}

			endpoint := FlowEndpoint[struct{}, string, int]{Name: run.Feature, StateVersion: 1, ReviewMaxAge: time.Hour}

			for i, trigger := range scenario.triggers {
				// Setup environment for this step
				if scenario.newerVerAt == i {
					// Manually update the version in DB to simulate a newer build having written it
					err := runtime.transaction(t.Context(), run.Tenant, func(tx *traced) error {
						saved, err := deps.Flows.Lock(t.Context(), tx, run.Feature, run.ID)
						if err != nil {
							return err
						}
						saved.StateVersion = 2
						return deps.Flows.Save(t.Context(), tx, saved)
					})
					if err != nil {
						t.Fatal(err)
					}
					model.stateVersion = 2
				}
				if scenario.corruptAt == i {
					err := runtime.transaction(t.Context(), run.Tenant, func(tx *traced) error {
						saved, err := deps.Flows.Lock(t.Context(), tx, run.Feature, run.ID)
						if err != nil {
							return err
						}
						// Valid JSONB that fails to decode into the flow's string state type.
						saved.StateData = []byte(`["not-a-string"]`)
						return deps.Flows.Save(t.Context(), tx, saved)
					})
					if err != nil {
						t.Fatal(err)
					}
					model.invalidState = true
				}
				if scenario.expireAt == i {
					clock.Advance(2 * time.Hour) // pass expiry
					model.expired = true
				}

				// Find this transition in model
				found := false
				var expectedModel flowModelState
				for _, step := range flowModelSteps(model) {
					if step.name == trigger && step.next.state == scenario.wants[i] {
						// There can be intermediate steps like clock expire, but here we just
						// find the next model state directly if it matches our scenario step.
						// Wait, flowModelSteps gives all valid next steps.
						// Since we manually modified model to reflect environment changes,
						// the trigger should give us the wanted state.
						found = true
						expectedModel = step.next
						break
					}
				}
				if !found {
					t.Fatalf("Model does not permit transition %s from %+v to state %d", trigger, model, scenario.wants[i])
				}
				model = expectedModel

				// Execute trigger
				_, err := endpoint.transitionFlow(t.Context(), runtime, platform.Identity{Tenant: run.Tenant}, run.ID, trigger, nil, nil)

				// Verify DB state matches model
				got := readFlow(t, runtime, run, model.guardHeld)

				switch model.state {
				case mPending:
					if got.State != flowPending {
						t.Fatalf("want pending, got %s", got.State)
					}
				case mRunning:
					if got.State != flowRunning {
						t.Fatalf("want running, got %s", got.State)
					}
				case mReady:
					if got.State != flowReady {
						t.Fatalf("want ready, got %s", got.State)
					}
				case mCompleted:
					if got.State != flowCompleted {
						t.Fatalf("want completed, got %s", got.State)
					}
				case mApplied:
					if got.State != flowApplied {
						t.Fatalf("want applied, got %s", got.State)
					}
				case mDiscarded:
					if got.State != flowDiscarded {
						t.Fatalf("want discarded, got %s", got.State)
					}
				case mFailed:
					if got.State != flowFailed {
						t.Fatalf("want failed, got %s", got.State)
					}
					if model.invalidState && got.FailureCode != invalidFlowState {
						t.Fatalf("want failure code %s, got %s", invalidFlowState, got.FailureCode)
					}
				case mTimedOut:
					if got.State != flowTimedOut {
						t.Fatalf("want timed_out, got %s", got.State)
					}
				}

				// Handle expected errors
				switch {
				case scenario.newerVerAt == i:
					if !errors.Is(err, ErrNewerStateVersion) {
						t.Fatalf("want ErrNewerStateVersion, got %v", err)
					}
				case scenario.expireAt == i:
					errStatus, _ := Answer(err)
					if errStatus != 409 {
						t.Fatalf("want conflict for expiry, got %v", err)
					}
				case scenario.corruptAt == i:
					errStatus, _ := Answer(err)
					if errStatus != 409 {
						t.Fatalf("want conflict for corrupt state, got %v", err)
					}
				case err != nil:
					t.Fatalf("unexpected error for trigger %s: %v", trigger, err)
				}
			}
		})
	}
}
