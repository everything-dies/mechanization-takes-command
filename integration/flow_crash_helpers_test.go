package integration

// Flow gate boundaries
//  1 Submission before commit
//  2 Submission after commit
//  3 Competing submissions
//  4 Protected write versus submission
//  5 Queued dispatch
//  6 Accepted dispatch before saving
//  7 Replaced dispatch attempt
//  8 Discarded or missing dispatch job
//  9 Poll result before commit
// 10 Interrupted sweep page
// 11 Expiry versus completion
// 12 Callback before dispatch result
// 13 Callback signature claim
// 14 Callback file store
// 15 Committed callback before reply
// 16 Competing callbacks
// 17 Competing review decisions
// 18 Committed review decision before reply
// 19 Apply rollback after guard removal
// 20 Review expiry versus decision
// 21 Submission before relay
// 22 Accepted delivery before saving
// 23 Committed event before acknowledgement
// 24 Completion before relay saves
// 25 Retention versus late traffic
// 26 River leader handover

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/internal/documents"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	pilotFlowResult = `{"sampleSize":410}`
	pilotSweep      = sampleSizeQueue + ".sweep"
	pilotPoll       = sampleSizeQueue + ".poll"
	pilotLockQuery  = "FROM public.flow_runs"
	flowTenant      = `INSERT INTO public.tenants (id, name, region) VALUES ('lisbon', 'Lisbon', 'eu-central')`
)

type flowHostFixture struct {
	ctx                   context.Context
	pool, admin           *pgxpool.Pool
	binary, issuer, token string
	pubsub, broker        string
	outside               *flowExperimentation
}

func newFlowHost(test *testing.T, holdDispatch, holdPoll bool, setup ...string) flowHostFixture {
	test.Helper()
	binary := testHostBinary(test)
	ctx, cancel := context.WithTimeout(test.Context(), 100*time.Second)
	test.Cleanup(cancel)
	pool := sampleSizePool(test, append([]string{flowTenant}, setup...)...)
	gate := make(chan struct{})
	close(gate)
	pubsub := hostPubSub(test, gate, make(chan struct{}))
	broker := hostKafka(test, nil, "rebalance")
	issuer, token, _ := hostHTTP(test, "write", "")
	return flowHostFixture{
		ctx: ctx, pool: pool, admin: storetest.Admin(test, pool), binary: binary, issuer: issuer, token: token,
		pubsub: pubsub.Addr, broker: broker.Addr(), outside: newFlowExperimentation(test, holdDispatch, holdPoll),
	}
}

func (fixture flowHostFixture) start(test *testing.T, name, database, sweep, poll string) *runningHost {
	test.Helper()
	env := hostEnvironment(test, fixture.pool, database, fixture.issuer, fixture.pubsub, fixture.broker,
		map[string]string{"experimentation": fixture.outside.url}, map[string]string{pilotSweep: sweep, pilotPoll: poll})
	host := startHost(test, fixture.ctx, fixture.binary, env, name)
	waitHost(test, fixture.ctx, name+" readiness", func() bool {
		return host.status(test, fixture.ctx, "/readyz", "") == http.StatusOK
	})
	return host
}

type flowSubmission struct {
	code int
	body []byte
	err  error
}

func (fixture flowHostFixture) submit(host *runningHost, path, key string) <-chan flowSubmission {
	answer := make(chan flowSubmission, 1)
	go func() {
		request, err := http.NewRequestWithContext(fixture.ctx, http.MethodPost, host.base+path, strings.NewReader(`{"minimumEffect":0.05}`))
		if err != nil {
			answer <- flowSubmission{err: err}
			return
		}
		request.Header.Set("Authorization", "Bearer "+fixture.token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", key)
		request.Header.Set(platform.TraceHeader, key)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			answer <- flowSubmission{err: err}
			return
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		answer <- flowSubmission{code: response.StatusCode, body: body, err: err}
	}()
	return answer
}

func acceptedFlow(test *testing.T, answer flowSubmission) string {
	test.Helper()
	var status platform.Status
	decode := json.Unmarshal(answer.body, &status)
	if answer.err != nil || answer.code != http.StatusAccepted || decode != nil || status.ID == "" || status.State != "pending" {
		test.Fatalf("submission = %d %s, request error = %v, decode = %v, want 202 and pending run ID", answer.code, answer.body, answer.err, decode)
	}
	return status.ID
}

func interruptedSubmission(test *testing.T, ctx context.Context, answer <-chan flowSubmission) {
	test.Helper()
	result := waitRelayEvent(test, ctx, answer)
	if result.code != 0 || result.err == nil || ctx.Err() != nil {
		test.Fatalf("interrupted submission = %d %s, error = %v, want connection closed before HTTP response", result.code, result.body, result.err)
	}
}

type flowRowLock struct {
	tx  pgx.Tx
	pid int
}

func lockFlowRow(test *testing.T, ctx context.Context, admin *pgxpool.Pool, query string, args ...any) flowRowLock {
	test.Helper()
	tx, err := admin.Begin(ctx)
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
	var pid int
	if err := tx.QueryRow(ctx, query, args...).Scan(&pid); err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		test.Fatalf("lock row using %q: %v", query, err)
	}
	return flowRowLock{tx, pid}
}

func (lock flowRowLock) release(test *testing.T, ctx context.Context) {
	test.Helper()
	if err := lock.tx.Commit(ctx); err != nil {
		test.Fatalf("release row lock: %v", err)
	}
}

func waitFlowLocks(test *testing.T, ctx context.Context, admin *pgxpool.Pool, blocker int, query string, want int) {
	test.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	waitHost(test, ctx, fmt.Sprintf("%d blocked queries containing %q", want, query), func() bool {
		var got int
		err := admin.QueryRow(ctx, `WITH RECURSIVE waiters AS MATERIALIZED (
			SELECT pid, query, pg_blocking_pids(pid) AS blockers FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
		), chain(pid) AS (
			SELECT $2::integer UNION SELECT waiters.pid FROM waiters JOIN chain ON chain.pid = ANY(waiters.blockers)
		)
		SELECT count(*) FROM waiters WHERE strpos(query, $1) > 0 AND cardinality(blockers) > 0
			AND ($2 = 0 OR pid IN (SELECT pid FROM chain))`, query, blocker).Scan(&got)
		if err != nil {
			test.Fatalf("read PostgreSQL lock waiters: %v", err)
		}
		return got >= want
	})
}

func requireSubmissionRows(test *testing.T, admin *pgxpool.Pool, want int) {
	test.Helper()
	var runs, guards, cities, jobs, answers int
	err := admin.QueryRow(test.Context(), `SELECT
		(SELECT count(*) FROM public.flow_runs),
		(SELECT count(*) FROM public.flow_guards),
		(SELECT count(*) FROM public.flow_run_tenants),
		(SELECT count(*) FROM public.river_job WHERE queue = $2 OR $3 = 0),
		(SELECT count(*) FROM public.documents WHERE name = $1)`, documents.Idempotency, sampleSizeQueue, want).
		Scan(&runs, &guards, &cities, &jobs, &answers)
	if err != nil || runs != want || guards != want || cities != want || jobs != want || answers != want {
		test.Fatalf("submission rows runs=%d guards=%d city links=%d dispatch jobs=%d stored answers=%d, error = %v, want %d each",
			runs, guards, cities, jobs, answers, err, want)
	}
}

type flowMessageCount struct {
	topic string
	count int
}

func requireFlowOutcome(test *testing.T, admin *pgxpool.Pool, id, state, result string, total, guards int, notifications flowMessageCount) {
	test.Helper()
	var runs, matching, allRuns, guardRows, messages int
	var actualState, actualResult string
	err := admin.QueryRow(test.Context(), `SELECT
		count(*), count(*) FILTER (WHERE state = $2 AND result IS NOT DISTINCT FROM NULLIF($3, '')::jsonb),
		coalesce(max(state), ''), coalesce(max(result::text), ''),
		(SELECT count(*) FROM public.flow_runs),
		(SELECT count(*) FROM public.flow_guards WHERE $1 = '' OR run_id = $1),
		(SELECT count(*) FROM public.outbox_messages WHERE topic = $4)
		FROM public.flow_runs WHERE $1 = '' OR id = $1`, id, state, result, notifications.topic).
		Scan(&runs, &matching, &actualState, &actualResult, &allRuns, &guardRows, &messages)
	wantRuns := 1
	if id == "" {
		wantRuns = 0
	}
	if err != nil || runs != wantRuns || matching != wantRuns || allRuns != total || guardRows != guards || messages != notifications.count {
		test.Fatalf("run %q rows=%d total=%d state=%q result=%q guards=%d topic %q messages=%d, error = %v, want rows=%d total=%d state=%q result=%q guards=%d messages=%d",
			id, runs, allRuns, actualState, actualResult, guardRows, notifications.topic, messages, err, wantRuns, total, state, result, guards, notifications.count)
	}
}

func waitFlowState(test *testing.T, fixture flowHostFixture, id, want string) {
	test.Helper()
	waitHost(test, fixture.ctx, fmt.Sprintf("run %s to become %s", id, want), func() bool {
		var state string
		if err := fixture.admin.QueryRow(fixture.ctx, "SELECT state FROM public.flow_runs WHERE id = $1", id).Scan(&state); err != nil {
			test.Fatal(err)
		}
		return state == want
	})
}

func flowFixtureExec(test *testing.T, ctx context.Context, admin *pgxpool.Pool, want int64, query string, args ...any) {
	test.Helper()
	tag, err := admin.Exec(ctx, query, args...)
	if err != nil || tag.RowsAffected() != want {
		test.Fatalf("fixture %q changed %d rows, error = %v, want %d", query, tag.RowsAffected(), err, want)
	}
}

func freeKilledFlowLease(test *testing.T, fixture flowHostFixture, schedule string) {
	test.Helper()
	// M7-02: a killed host can leave the lease held for two minutes.
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.schedule_state
		SET locked_until = clock_timestamp() - interval '1 minute'
		WHERE tenant = 'lisbon' AND job_name = $1`, schedule)
}

// freeKilledRiverLeader lets the next host lead at once. River keeps the lease of a killed leader for 15 seconds.
func freeKilledRiverLeader(test *testing.T, fixture flowHostFixture) {
	test.Helper()
	if _, err := fixture.admin.Exec(fixture.ctx, "DELETE FROM public.river_leader"); err != nil {
		test.Fatalf("free the lease of the killed River leader: %v", err)
	}
}

type experimentCall struct {
	key      string
	reply    chan int
	received chan bool
}

func (call experimentCall) respond(test *testing.T, ctx context.Context, status int) {
	test.Helper()
	call.reply <- status
	if !waitRelayEvent(test, ctx, call.received) {
		test.Fatalf("experimentation request for %q ended before response %d", call.key, status)
	}
}

type flowExperimentation struct {
	url             string
	dispatch, polls chan experimentCall
	mu              sync.Mutex
	calls           map[string]int
	jobs            map[string]string
}

func newFlowExperimentation(test *testing.T, holdDispatch, holdPoll bool) *flowExperimentation {
	test.Helper()
	outside := &flowExperimentation{
		dispatch: make(chan experimentCall, 16), polls: make(chan experimentCall, 16),
		calls: map[string]int{}, jobs: map[string]string{},
	}
	wait := func(request *http.Request, calls chan<- experimentCall, key string, fallback int, hold bool) int {
		if !hold {
			return fallback
		}
		call := experimentCall{key, make(chan int, 1), make(chan bool, 1)}
		select {
		case calls <- call:
		case <-request.Context().Done():
			return 0
		}
		select {
		case status := <-call.reply:
			call.received <- true
			return status
		case <-request.Context().Done():
			call.received <- false
			return 0
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sample-size-jobs", func(writer http.ResponseWriter, request *http.Request) {
		var input struct{ Key, City, PilotID string }
		if err := json.NewDecoder(request.Body).Decode(&input); err != nil || input.Key == "" || input.City != "lisbon" || input.PilotID == "" {
			test.Errorf("dispatch request = %+v, error = %v, want Lisbon pilot and key", input, err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		outside.mu.Lock()
		outside.calls[input.Key]++
		outside.mu.Unlock()
		switch status := wait(request, outside.dispatch, input.Key, http.StatusAccepted, holdDispatch); status {
		case 0:
		case http.StatusAccepted:
			outside.mu.Lock()
			job := outside.jobs[input.Key]
			if job == "" {
				job = strings.ReplaceAll(input.Key, "/", "-")
			}
			outside.jobs[input.Key] = job
			outside.mu.Unlock()
			platform.WriteJSON(writer, status, map[string]string{"jobId": job})
		default:
			writer.WriteHeader(status)
		}
	})
	mux.HandleFunc("GET /sample-size-jobs/{job}", func(writer http.ResponseWriter, request *http.Request) {
		job := request.PathValue("job")
		switch status := wait(request, outside.polls, job, http.StatusAccepted, holdPoll); status {
		case 0:
		case http.StatusOK:
			platform.WriteJSON(writer, http.StatusOK, map[string]any{"state": "done", "sampleSize": 410})
		default:
			platform.WriteJSON(writer, http.StatusOK, map[string]string{"state": "pending"})
		}
	})
	server := httptest.NewServer(mux)
	test.Cleanup(server.Close)
	outside.url = server.URL
	return outside
}

func (outside *flowExperimentation) requireJob(test *testing.T, key string, requests int) {
	test.Helper()
	outside.mu.Lock()
	defer outside.mu.Unlock()
	if outside.calls[key] != requests || outside.jobs[key] == "" || len(outside.jobs) != 1 {
		test.Fatalf("experimentation calls = %v, jobs = %v, want %d requests for %q and one job",
			outside.calls, outside.jobs, requests, key)
	}
}
