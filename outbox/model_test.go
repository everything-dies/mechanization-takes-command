package outbox

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

const (
	absent = iota
	pending
	claimed
	delivered
	deadletter
)
const (
	maxAttempts = 2
	maxCrashes  = 2
	maxReplays  = 1
)

type modelState struct {
	state, attempts, receipts, replay, owner [2]uint8
	crashes                                  uint8
}
type modelStep struct {
	name          string
	event, worker int
	received      bool
	next          modelState
}

func modelSteps(s modelState) []modelStep {
	var steps []modelStep
	add := func(name string, e, w int, received bool, n modelState) {
		steps = append(steps, modelStep{name, e, w, received, n})
	}
	for e := range s.state {
		n := s
		switch s.state[e] {
		case absent:
			n.state[e] = pending
			add("commit", e, 0, false, n)
		case pending:
			for w := 1; w <= 2; w++ {
				if s.owner[0] == uint8(w) || s.owner[1] == uint8(w) {
					continue
				}
				n = s
				n.state[e] = claimed
				n.owner[e] = uint8(w)
				n.attempts[e]++
				add("claim", e, w, false, n)
			}
		case claimed:
			n = s
			n.state[e] = delivered
			n.owner[e] = 0
			n.receipts[e] = 1
			add("success", e, 0, false, n)
			n = s
			n.state[e] = pending
			if n.attempts[e] == maxAttempts {
				n.state[e] = deadletter
			}
			n.owner[e] = 0
			add("failure", e, 0, false, n)
			if s.crashes < maxCrashes {
				for _, received := range []bool{false, true} {
					n = s
					n.state[e] = pending
					if n.attempts[e] == maxAttempts {
						n.state[e] = deadletter
					}
					n.owner[e] = 0
					n.crashes++
					if received {
						n.receipts[e] = 1
					}
					add("crash", e, 0, received, n)
				}
			}
		case deadletter:
			if s.replay[e] < maxReplays {
				n.state[e] = pending
				n.attempts[e] = 0
				n.replay[e]++
				add("replay", e, 0, false, n)
			}
		}
	}
	return steps
}

func checkModel(s modelState) error {
	if s.crashes > maxCrashes {
		return fmt.Errorf("crash bound: %+v", s)
	}
	for e, state := range s.state {
		if state > deadletter || s.attempts[e] > maxAttempts || s.replay[e] > maxReplays || s.receipts[e] > 1 || s.owner[e] > 2 || (state == claimed) != (s.owner[e] != 0) || (state == pending && s.attempts[e] >= maxAttempts) || (state == absent && (s.attempts[e] != 0 || s.receipts[e] != 0 || s.replay[e] != 0)) {
			return fmt.Errorf("invalid event %d: %+v", e, s)
		}
	}
	if s.owner[0] != 0 && s.owner[0] == s.owner[1] {
		return fmt.Errorf("worker claimed twice: %+v", s)
	}
	return nil
}

func TestOutboxRelayExhaustiveModel(t *testing.T) {
	states := []modelState{{}}
	index := map[modelState]int{states[0]: 0}
	reverse := [][]int{nil}
	transitions := 0
	for i := 0; i < len(states); i++ {
		s := states[i]
		if err := checkModel(s); err != nil {
			t.Fatal(err)
		}
		for _, step := range modelSteps(s) {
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
	// Reverse reachability checks that each committed event can finish from every state.
	for e := range 2 {
		seen := make([]bool, len(states))
		queue := []int{}
		for i, s := range states {
			if s.state[e] == delivered || s.state[e] == deadletter {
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
			if s.state[e] != absent && !seen[i] {
				t.Fatalf("event %d cannot finish from %+v", e, s)
			}
		}
	}
	t.Logf("reachable states: %d; transitions: %d", len(states), transitions)
}

type traceStore struct {
	platform.Store
	platform.Tx
	delivery   platform.Delivery
	event      platform.Outbound
	state      string
	failFinish bool
}

func (s *traceStore) Pending(context.Context) ([]string, error) { return nil, nil }
func (s *traceStore) Transaction(_ context.Context, _ platform.TxOptions, work func(platform.Tx) error) error {
	return work(s)
}
func (s *traceStore) DeliveryTenant(context.Context, platform.JobRef, string, string) (string, error) {
	return "tenant", nil
}
func (s *traceStore) LoadDelivery(context.Context, platform.JobRef, string) (platform.Delivery, platform.Outbound, string, error) {
	return s.delivery, s.event, s.state, nil
}
func (s *traceStore) FinishDelivery(_ context.Context, _ platform.JobRef, _ string, _ int, code string) error {
	if s.failFinish {
		return errors.New("persistence interrupted")
	}
	s.state = "sent"
	if code != "" {
		s.state = "failed"
	}
	return nil
}
func (*traceStore) UpkeepOutbox(context.Context, string, time.Time, time.Duration, time.Duration, time.Duration, func(platform.OutboxAlert)) error {
	return nil
}

type traceJobs struct {
	platform.Jobs
	work func(context.Context, platform.JobRef, string, int, int, time.Duration) error
}

func (j *traceJobs) RegisterRelay(_ string, _ int, work func(context.Context, platform.JobRef, string, int, int, time.Duration) error) error {
	j.work = work
	return nil
}
func (*traceJobs) RegisterOutboxUpkeep(time.Duration, func(context.Context) error) error { return nil }
func (*traceJobs) Complete(context.Context, platform.Tx, platform.JobRef) error          { return nil }
func (*traceJobs) Start(context.Context) error                                           { return nil }
func (*traceJobs) Stop(context.Context) error                                            { return nil }

type traceSink struct {
	keys     []string
	attempts []int
	effects  map[string]uint8
	result   error
	accept   bool
}

func (s *traceSink) Lookup(name string) (platform.Sink, bool) { return s, name == "audit" }
func (s *traceSink) Send(_ context.Context, event platform.Outbound, delivery platform.Delivery) error {
	key := event.DeliveryKey(delivery)
	s.keys = append(s.keys, key)
	s.attempts = append(s.attempts, delivery.Attempt)
	if s.accept && s.effects[key] == 0 {
		s.effects[key]++
	}
	return s.result
}

func TestOutboxRelayTraceValidation(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		results   []error
		accepts   []bool
		interrupt bool
		want      uint8
	}{
		{"retry", []error{platform.ErrUnavailable, nil}, []bool{false, true}, false, delivered},
		{"exhausted", []error{platform.ErrUnavailable, platform.ErrUnavailable}, []bool{false, false}, false, deadletter},
		{"accepted before crash", []error{nil, nil}, []bool{true, true}, true, delivered},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &traceStore{event: platform.Outbound{ID: "event", Tenant: "tenant"}, delivery: platform.Delivery{ID: "delivery", MessageID: "event", Sink: "audit"}, state: "pending"}
			jobs := &traceJobs{}
			sink := &traceSink{effects: map[string]uint8{}}
			service, err := factory.Build(platform.Dependencies{Deployment: platform.Deployment{Region: "region", Intervals: map[string]time.Duration{"retainSent": time.Hour, "alertAfter": time.Hour, "alertEvery": time.Hour}}, Store: store, Jobs: jobs, Sinks: sink}, func(_ *factory.Runtime, s *factory.Service) error { s.OutboxWorkers["audit"] = 1; return nil })
			if err != nil {
				t.Fatal(err)
			}
			if err = service.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := service.Stop(context.Background()); err != nil {
					t.Error(err)
				}
			})
			var state modelState
			advance := func(name string, actual modelState) {
				t.Helper()
				if err := checkModel(actual); err != nil {
					t.Fatal(err)
				}
				for _, step := range modelSteps(state) {
					if step.name == name && step.event == 0 && step.next == actual {
						state = actual
						return
					}
				}
				t.Fatalf("invalid %s transition: %+v -> %+v", name, state, actual)
			}
			actual := state
			actual.state[0] = pending
			advance("commit", actual)
			for i, result := range scenario.results {
				actual.state[0] = claimed
				actual.owner[0] = 1
				actual.attempts[0]++
				advance("claim", actual)
				sink.result = result
				sink.accept = scenario.accepts[i]
				store.failFinish = scenario.interrupt && i == 0
				err := jobs.work(t.Context(), platform.JobRef{ID: 1, Queue: "audit"}, "delivery", i+1, maxAttempts, time.Second)
				actual.owner[0] = 0
				actual.receipts[0] = sink.effects["event:audit"]
				action := "success"
				switch {
				case store.failFinish:
					action = "crash"
					actual.crashes++
					actual.state[0] = pending
					if !errors.Is(err, platform.ErrUnavailable) {
						t.Fatalf("interrupted finish: %v", err)
					}
				case result != nil:
					action = "failure"
					actual.state[0] = pending
					if store.state == "failed" {
						actual.state[0] = deadletter
					}
					if !errors.Is(err, platform.ErrUnavailable) {
						t.Fatalf("failure result: %v", err)
					}
				default:
					if err != nil || store.state != "sent" {
						t.Fatalf("success: state %s, error %v", store.state, err)
					}
					actual.state[0] = delivered
				}
				advance(action, actual)
			}
			if actual.state[0] != scenario.want {
				t.Fatalf("final state: %+v", actual)
			}
			if len(sink.keys) != 2 || sink.keys[0] != "event:audit" || sink.keys[1] != sink.keys[0] || len(sink.attempts) != 2 || sink.attempts[0] != 1 || sink.attempts[1] != 2 {
				t.Fatalf("delivery keys %v, attempts %v", sink.keys, sink.attempts)
			}
		})
	}
}
