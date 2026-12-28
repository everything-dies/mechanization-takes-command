package integration

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

const (
	rebalanceResult = `{"hourlyRate":350}`
	parkingProject  = "projects/parking"
	rebalanceSweep  = rebalanceFlow + ".sweep"
)

type eventFlowHost struct {
	flowHostFixture
	kafka *sarama.MockBroker
	queue *pstest.Server
}

func newEventFlowHost(test *testing.T, listener net.Listener) eventFlowHost {
	test.Helper()
	hostBinary := testHostBinary(test)
	ctx, cancel := context.WithTimeout(test.Context(), 100*time.Second)
	test.Cleanup(cancel)
	pool := sampleSizePool(test, flowTenant)
	admin := storetest.Admin(test, pool)
	gate := make(chan struct{})
	close(gate)
	queue := hostPubSub(test, gate, make(chan struct{}))
	issuer, token, _ := hostHTTP(test, "write", "")
	return eventFlowHost{
		flowHostFixture: flowHostFixture{ctx: ctx, pool: pool, admin: admin, binary: hostBinary, issuer: issuer, token: token},
		kafka:           hostKafka(test, listener, rebalanceSink), queue: queue,
	}
}

func (fixture eventFlowHost) start(test *testing.T, name, database string, services, intervals map[string]string, overrides ...string) *runningHost {
	test.Helper()
	env := hostEnvironment(test, fixture.pool, database, fixture.issuer, fixture.queue.Addr, fixture.kafka.Addr(), services, intervals)
	env = append(env, "SC_TOPICS="+`{"tariffChanges":"tariff-changes","rebalance":"zone-rebalance"}`)
	host := startHost(test, fixture.ctx, fixture.binary, append(env, overrides...), name)
	waitHost(test, fixture.ctx, name+" readiness", func() bool {
		return host.status(test, fixture.ctx, "/readyz", "") == http.StatusOK
	})
	return host
}

func (fixture eventFlowHost) submitRebalance(test *testing.T, host *runningHost, key string) string {
	test.Helper()
	return acceptedFlow(test, waitRelayEvent(test, fixture.ctx, fixture.submit(host, rebalanceSubmit, key)))
}

func (fixture eventFlowHost) publishCompletion(test *testing.T, run string) string {
	test.Helper()
	reply, err := fixture.queue.GServer.Publish(fixture.ctx, &pubsubpb.PublishRequest{
		Topic: parkingProject + "/topics/" + rebalanceTopic,
		Messages: []*pubsubpb.PubsubMessage{{
			Data: []byte(rebalanceBody(run)), Attributes: map[string]string{"tenant": "lisbon"},
		}},
	})
	if err != nil || len(reply.GetMessageIds()) != 1 {
		test.Fatalf("publish completion for %s: %v, error %v, want one message ID", run, reply, err)
	}
	return reply.MessageIds[0]
}

func (fixture eventFlowHost) awaitCompletionAck(test *testing.T, message string, deliveries int) {
	test.Helper()
	waitHost(test, fixture.ctx, fmt.Sprintf("Pub/Sub acknowledgement for message %s after %d deliveries", message, deliveries), func() bool {
		got := fixture.queue.Message(message)
		if got.Deliveries > deliveries || got.Acks > 1 || got.Acks == 1 && got.Deliveries != deliveries {
			test.Fatalf("message %s has %d deliveries and %d acknowledgements, want %d and one", message, got.Deliveries, got.Acks, deliveries)
		}
		return got.Acks == 1
	})
}

func (fixture eventFlowHost) requireProduces(test *testing.T, want ...string) {
	test.Helper()
	var keys []string
	for _, exchange := range fixture.kafka.History() {
		request, ok := exchange.Request.(*sarama.ProduceRequest)
		if !ok {
			continue
		}
		// Sarama's decoded ProduceRequest keeps its wire records private.
		topics := reflect.ValueOf(request).Elem().FieldByName("records")
		partitions := topics.MapIndex(reflect.ValueOf(rebalanceSink))
		if topics.Len() != 1 || !partitions.IsValid() || partitions.Len() != 1 {
			test.Fatalf("ProduceRequest topics = %v, want only %q partition 0", topics.MapKeys(), rebalanceSink)
		}
		partition := partitions.MapIndex(reflect.ValueOf(int32(0)))
		if !partition.IsValid() || partition.FieldByName("RecordBatch").IsNil() {
			test.Fatalf("ProduceRequest partition 0 = %v, want a Kafka record batch", partition)
		}
		records := partition.FieldByName("RecordBatch").Elem().FieldByName("Records")
		if records.Len() != 1 {
			test.Fatalf("ProduceRequest records = %d, want one", records.Len())
		}
		keys = append(keys, string(records.Index(0).Elem().FieldByName("Key").Bytes()))
	}
	if !slices.Equal(keys, want) {
		test.Fatalf("ProduceRequest message-id keys = %q, want %q", keys, want)
	}
}

func (fixture eventFlowHost) relay(test *testing.T, run string) (key, deliveryState string, jobID int64) {
	test.Helper()
	err := fixture.admin.QueryRow(fixture.ctx, `SELECT m.id || ':' || d.sink, d.state, d.job_id
		FROM public.flow_runs AS r JOIN public.outbox_deliveries AS d ON (d.tenant, d.id) = (r.tenant, r.delivery_id)
		JOIN public.outbox_messages AS m ON (m.tenant, m.id) = (d.tenant, d.message_id)
		WHERE r.id = $1 AND d.sink = $2 AND m.topic = $3`, run, rebalanceSink, rebalanceRequest).Scan(&key, &deliveryState, &jobID)
	if err != nil {
		test.Fatalf("request delivery for run %s: %v", run, err)
	}
	return key, deliveryState, jobID
}

func (fixture eventFlowHost) waitRelay(test *testing.T, run string, attempts int) {
	test.Helper()
	waitHost(test, fixture.ctx, "sent request delivery for "+run, func() bool {
		_, state, _ := fixture.relay(test, run)
		return state == "sent"
	})
	_, _, job := fixture.relay(test, run)
	waitDispatchJob(test, fixture.pool, platform.JobRef{ID: job, Queue: rebalanceSink}, "completed", attempts)
}

func (fixture eventFlowHost) snapshot(test *testing.T, run string) string {
	test.Helper()
	var row string
	if err := fixture.admin.QueryRow(fixture.ctx, `SELECT to_jsonb(r)::text FROM public.flow_runs AS r WHERE id = $1`, run).Scan(&row); err != nil {
		test.Fatalf("read full flow row %s: %v", run, err)
	}
	return row
}

func (fixture eventFlowHost) requireCompleted(test *testing.T, run string) {
	test.Helper()
	requireFlowOutcome(test, fixture.admin, run, "completed", rebalanceResult, 1, 0, flowMessageCount{rebalanceNotification, 1})
}

func TestFlowEventKillBeforeRelay(test *testing.T) {
	testFlowEventRelayCrash(test, "SELECT delivery.tenant", false)
}

func TestFlowEventKillAfterSinkAccepts(test *testing.T) {
	testFlowEventRelayCrash(test, "SET state = $1, error_code = $2, attempts = $7", true)
}

func testFlowEventRelayCrash(test *testing.T, query string, accepted bool) {
	test.Helper()
	fixture := newEventFlowHost(test, nil)
	// Audit deliveries use the same relay SQL as the request, so the proxy could hold one of them.
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `INSERT INTO public.river_queue (name, paused_at, updated_at)
		VALUES ('audit', statement_timestamp(), statement_timestamp())`)
	boundary := newPostgresBoundary(query)
	boundary.beforeQuery = !accepted
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	intervals := map[string]string{rebalanceSweep: "3s"}
	host := fixture.start(test, "parking-relay-interrupted", address, nil, intervals)
	awaitFlowSweeps(test, fixture.admin, rebalanceFlow, 1)
	run := fixture.submitRebalance(test, host, "central-relay")
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	key, state, _ := fixture.relay(test, run)
	if state != "pending" {
		test.Fatalf("request delivery at crash boundary = %q, want pending", state)
	}
	requireFlowOutcome(test, fixture.admin, run, "pending", "", 1, 0, flowMessageCount{rebalanceNotification, 0})
	var keys []string
	if accepted {
		keys = append(keys, key)
	}
	fixture.requireProduces(test, keys...)
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	ageInterruptedJob(test, fixture.ctx, fixture.pool, rebalanceSink)
	freeKilledRiverLeader(test, fixture.flowHostFixture)
	flowFixtureExec(test, fixture.ctx, fixture.admin, 1, `UPDATE public.river_queue
		SET paused_at = NULL, updated_at = statement_timestamp() WHERE name = 'audit'`)

	restart := fixture.start(test, "parking-relay-resumed", "", nil, intervals)
	defer restart.stop(test, syscall.SIGTERM)
	fixture.waitRelay(test, run, 2)
	fixture.awaitCompletionAck(test, fixture.publishCompletion(test, run), 1)
	fixture.requireCompleted(test, run)
	fixture.requireProduces(test, append(keys, key)...)
}

func TestFlowEventKillAfterCompleteBeforeAck(test *testing.T) {
	fixture := newEventFlowHost(test, nil)
	boundary := newPostgresBoundary("UPDATE public.flow_runs")
	boundary.afterCommit = true
	armed := make(chan struct{})
	boundary.armed = armed
	address, stopProxy := startPostgresProxy(test, fixture.pool, boundary)
	intervals := map[string]string{rebalanceSweep: "3s"}
	host := fixture.start(test, "parking-completion-interrupted", address, nil, intervals)
	awaitFlowSweeps(test, fixture.admin, rebalanceFlow, 1)
	run := fixture.submitRebalance(test, host, "central-completion")
	fixture.waitRelay(test, run, 1)
	close(armed)
	message := fixture.publishCompletion(test, run)
	waitRelayEvent(test, fixture.ctx, boundary.reached)
	fixture.requireCompleted(test, run)
	completed := fixture.snapshot(test, run)
	if got := fixture.queue.Message(message); got.Deliveries != 1 || got.Acks != 0 {
		test.Fatalf("message at crash boundary has %d deliveries and %d acknowledgements, want one and zero", got.Deliveries, got.Acks)
	}
	host.stop(test, syscall.SIGKILL)
	stopProxy()
	// Move the broker past the acknowledgement deadline of the killed host. It deletes a message after 10 minutes.
	fixture.queue.SetTimeNowFunc(func() time.Time { return time.Now().Add(5 * time.Minute) })

	restart := fixture.start(test, "parking-completion-resumed", "", nil, intervals)
	defer restart.stop(test, syscall.SIGTERM)
	fixture.awaitCompletionAck(test, message, 2)
	fixture.requireCompleted(test, run)
	requireFlowOutcome(test, fixture.admin, run, "completed", rebalanceResult, 1, 0, flowMessageCount{"audit", 2})
	if got := fixture.snapshot(test, run); got != completed {
		test.Fatalf("redelivery changed the run from %s to %s", completed, got)
	}
}

func TestFlowEventResultBeforeRelayRecordsSent(test *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(test.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { _ = listener.Close() })
	reached, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	fixture := newEventFlowHost(test, produceGate{listener, sync.OnceFunc(func() { close(reached) }), release})
	test.Cleanup(unblock)

	host := fixture.start(test, "parking-early-result", "", nil, map[string]string{rebalanceSweep: "3s"})
	awaitFlowSweeps(test, fixture.admin, rebalanceFlow, 1)
	run := fixture.submitRebalance(test, host, "central-early-result")
	waitRelayEvent(test, fixture.ctx, reached)
	key, _, _ := fixture.relay(test, run)
	fixture.requireProduces(test, key)
	message := fixture.publishCompletion(test, run)
	waitFlowState(test, fixture.flowHostFixture, run, "completed")
	fixture.requireCompleted(test, run)
	completed := fixture.snapshot(test, run)
	if _, state, _ := fixture.relay(test, run); state != "pending" {
		test.Fatalf("request delivery before ProduceResponse = %q, want pending", state)
	}
	unblock()
	fixture.waitRelay(test, run, 1)
	fixture.awaitCompletionAck(test, message, 1)
	host.stop(test, syscall.SIGTERM)
	fixture.requireCompleted(test, run)
	if got := fixture.snapshot(test, run); got != completed {
		test.Fatalf("recording the send changed the completed run from %s to %s", completed, got)
	}
	fixture.requireProduces(test, key)
}

type produceGate struct {
	net.Listener
	reached func()
	release <-chan struct{}
}

func (gate produceGate) Accept() (net.Conn, error) {
	conn, err := gate.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &produceGateConn{Conn: conn, gate: gate}, nil
}

type produceGateConn struct {
	net.Conn
	gate          produceGate
	body, produce bool
}

func (conn *produceGateConn) Read(buffer []byte) (int, error) {
	// MockBroker reads the length and the body of a request separately.
	n, err := io.ReadFull(conn.Conn, buffer)
	if err == nil && conn.body {
		conn.produce = binary.BigEndian.Uint16(buffer) == 0
	}
	conn.body = !conn.body
	return n, err
}

func (conn *produceGateConn) Write(data []byte) (int, error) {
	if conn.produce {
		conn.gate.reached()
		<-conn.gate.release
	}
	return conn.Conn.Write(data)
}
