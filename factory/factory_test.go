package factory

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

func TestGuardedAnswerAndRetryClassification(test *testing.T) {
	err := fmt.Errorf("%w: private price pilot details", platform.ErrGuarded)
	if status, message := Answer(err); status != http.StatusConflict || message != "the resource is guarded by an open flow" {
		test.Fatalf("guarded answer = %d %q, want 409 with the safe guard message", status, message)
	}
	if DefaultTransient(err) {
		test.Fatalf("DefaultTransient(%v) = true, want false", err)
	}
}

func TestIdentifyRequiresTheBearerSchemeAndAVerifier(test *testing.T) {
	runtime := New(platform.Dependencies{Tokens: fake.Tokens{"valid": {UserID: "ana"}}})
	for _, scenario := range []struct {
		header string
		status int
	}{
		{"Bearer valid", http.StatusOK},
		{"bearer valid", http.StatusOK},
		{"valid", http.StatusUnauthorized},
		{"Basic valid", http.StatusUnauthorized},
		{"Bearer ", http.StatusUnauthorized},
	} {
		request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/", nil)
		request.Header.Set("Authorization", scenario.header)
		identity, err := runtime.Identify(request)
		if status, _ := Answer(err); status != scenario.status || (status == http.StatusOK && identity.UserID != "ana") {
			test.Errorf("%q: identity %+v, status %d, error %v", scenario.header, identity, status, err)
		}
	}
	request := httptest.NewRequestWithContext(test.Context(), http.MethodGet, "/", nil)
	request.Header.Set("Authorization", "Bearer valid")
	if _, err := New(platform.Dependencies{}).Identify(request); !errors.Is(err, platform.ErrUnavailable) {
		test.Errorf("missing verifier returned %v", err)
	}
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	if _, err := runtime.Identify(request.WithContext(ctx)); !errors.Is(err, platform.ErrUnavailable) {
		test.Errorf("cancelled request returned %v", err)
	}
}

func TestOnceRunsTheWorkOnceUnderConcurrency(test *testing.T) {
	runtime := New(platform.Dependencies{Store: newPostgresStore(test)})
	var effects atomic.Int32
	var group sync.WaitGroup
	statuses := make([]int, 20)
	for index := range statuses {
		group.Add(1)
		go func() {
			defer group.Done()
			status, _, err := runtime.Once(context.Background(), "acme", "capture", "key-1", "same", func(platform.Tx) (int, any, error) {
				effects.Add(1)
				return http.StatusCreated, map[string]string{"id": "p1"}, nil
			})
			if err != nil {
				test.Error(err)
			}
			statuses[index] = status
		}()
	}
	group.Wait()
	if effects.Load() != 1 {
		test.Fatalf("the work ran %d times", effects.Load())
	}
	for _, status := range statuses {
		if status != http.StatusCreated {
			test.Fatalf("a repeat answered %d", status)
		}
	}
}

func TestOnceRefusesTheSameKeyForADifferentRequestAndIsolatesTenants(test *testing.T) {
	runtime := New(platform.Dependencies{Store: newPostgresStore(test)})
	work := func(platform.Tx) (int, any, error) { return http.StatusCreated, "ok", nil }
	if _, _, err := runtime.Once(context.Background(), "acme", "capture", "k", "a", work); err != nil {
		test.Fatal(err)
	}
	if _, _, err := runtime.Once(context.Background(), "acme", "capture", "k", "b", work); !errors.Is(err, ErrDifferentRequest) {
		test.Fatalf("want 422, got %v", err)
	}
	if _, _, err := runtime.Once(context.Background(), "globex", "capture", "k", "b", work); err != nil {
		test.Fatalf("another tenant's same key must be free: %v", err)
	}
}

func TestCallRetriesTransientFailuresWithGrowingWaitsThenOpensTheBreaker(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		clock := fake.NewClock()
		runtime := New(platform.Dependencies{Clock: clock})
		policy := Policy{Dependency: "carrier", Attempts: 4, Base: 100 * time.Millisecond, Max: time.Second, Failures: 4, Cooldown: 30 * time.Second}
		calls := 0
		var sleeps []time.Duration
		var lastAttempt time.Time
		_, err := RunService(context.Background(), policy, runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown), true, func(context.Context) (string, error) {
			now := time.Now()
			if calls > 0 {
				sleeps = append(sleeps, now.Sub(lastAttempt))
			}
			lastAttempt = now
			calls++
			return "", platform.ErrUnavailable
		})
		if !errors.Is(err, platform.ErrUnavailable) || calls != 4 {
			test.Fatalf("calls %d, err %v", calls, err)
		}
		if len(sleeps) != 3 {
			test.Fatalf("want 3 waits, got %v", sleeps)
		}
		for index := 1; index < len(sleeps); index++ {
			if sleeps[index] <= sleeps[index-1]/2 || sleeps[index] < policy.Base<<uint(index) {
				test.Fatalf("waits do not grow: %v", sleeps)
			}
		}
		if !runtime.Breaker("carrier", 4, policy.Cooldown).Open() {
			test.Fatal("the breaker should be open after 4 failures")
		}
		calls = 0
		if _, err := RunService(context.Background(), policy, runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown), true, func(context.Context) (string, error) { calls++; return "ok", nil }); !errors.Is(err, ErrBreakerOpen) || calls != 0 {
			test.Fatalf("an open breaker must fail at once: calls %d, err %v", calls, err)
		}
		time.Sleep(31 * time.Second)
		if result, err := RunService(context.Background(), policy, runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown), true, func(context.Context) (string, error) { return "ok", nil }); err != nil || result != "ok" {
			test.Fatalf("the trial after the cooldown must pass: %v", err)
		}
		if runtime.Breaker("carrier", 4, policy.Cooldown).Open() {
			test.Fatal("a good trial must close the breaker")
		}
	})
}

func TestCallNeverRetriesARejection(test *testing.T) {
	runtime := New(platform.Dependencies{Clock: fake.NewClock()})
	calls := 0
	policy := Policy{Dependency: "provider", Attempts: 5, Base: time.Millisecond, Failures: 3}
	_, err := RunService(context.Background(), policy, runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown), true,
		func(context.Context) (int, error) { calls++; return 0, platform.ErrRejected })
	if !errors.Is(err, platform.ErrRejected) || calls != 1 {
		test.Fatalf("calls %d, err %v", calls, err)
	}
	if status, _ := Answer(err); status != http.StatusUnprocessableEntity {
		test.Fatalf("a rejection answers %d", status)
	}
}

func TestLimiterIsPerCallerAndRefills(test *testing.T) {
	clock := fake.NewClock()
	runtime := New(platform.Dependencies{Clock: clock})
	limiter := runtime.Limiter("quotes", 1, 2)
	tokens := fake.Tokens{
		"key-partner-1": {UserID: "partner-1", Tenant: "acme", Roles: []string{"partner"}, APIKey: "key-partner-1"},
		"key-partner-2": {UserID: "partner-2", Tenant: "acme", Roles: []string{"partner"}, APIKey: "key-partner-2"},
	}
	one, two := tokens["key-partner-1"], tokens["key-partner-2"]
	for index := 0; index < 2; index++ {
		if err := limiter.Allow(one); err != nil {
			test.Fatal(err)
		}
	}
	var retry RetryAfter
	if err := limiter.Allow(one); !errors.As(err, &retry) || retry.Seconds < 1 {
		test.Fatalf("want a 429 with Retry-After, got %v", err)
	}
	if err := limiter.Allow(two); err != nil {
		test.Fatalf("another key has its own allowance: %v", err)
	}
	clock.Advance(time.Second)
	if err := limiter.Allow(one); err != nil {
		test.Fatalf("the bucket must refill: %v", err)
	}
}

func TestWorkersRefuseWhenFullAndLoseNothingAccepted(test *testing.T) {
	release := make(chan struct{})
	var done atomic.Int32
	workers := NewWorkers(3, 1, func(context.Context, int) error { <-release; done.Add(1); return nil })
	accepted, refused := 0, 0
	for index := 0; index < 20; index++ {
		if err := workers.Submit(index); err == nil {
			accepted++
		} else if errors.Is(err, ErrFull) {
			refused++
		}
	}
	close(release)
	workers.Stop()
	if refused == 0 || int(done.Load()) != accepted {
		test.Fatalf("accepted %d, done %d, refused %d", accepted, done.Load(), refused)
	}
}

func TestServiceStartsAndDrainsWorkers(test *testing.T) {
	release := make(chan struct{})
	workers := newWorkers(1, 1, func(context.Context, struct{}) error {
		<-release
		return nil
	})
	service, err := Build(platform.Dependencies{}, func(_ *Runtime, service *Service) error {
		service.workers = append(service.workers, workers)
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	if err := workers.Submit(struct{}{}); err == nil {
		test.Fatal("accepted work before Start")
	}
	if err := service.Start(test.Context()); err != nil {
		test.Fatal(err)
	}
	if err := workers.Submit(struct{}{}); err != nil {
		test.Fatal(err)
	}
	expired, cancel := context.WithDeadline(test.Context(), time.Time{})
	defer cancel()
	if err := service.Stop(expired); !errors.Is(err, context.DeadlineExceeded) {
		test.Errorf("Stop returned %v while accepted work was blocked", err)
	}
	close(release)
	if err := service.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
}

func TestOnceReplaysAnAnswerStoredBeforeBodyJSON(test *testing.T) {
	database := newPostgresStore(test)
	ctx := test.Context()
	if err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		_, err := tx.Put(idempotencyTable, "approve/key", map[string]any{
			"fingerprint": "same", "status": http.StatusCreated, "body": "approved",
		}, platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	runtime := New(platform.Dependencies{Store: database})
	status, body, err := runtime.Once(ctx, "lisbon", "approve", "key", "same", func(platform.Tx) (int, any, error) {
		test.Error("replay ran the work")
		return 0, nil, nil
	})
	if err != nil || status != http.StatusCreated || string(body) != `"approved"` {
		test.Fatalf("legacy answer returned %d %s, %v", status, body, err)
	}
}
