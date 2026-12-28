package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"github.com/IBM/sarama"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"
)

var buildTestHost = sync.OnceValues(func() (string, error) {
	testImage, err := os.Executable()
	if err != nil {
		return "", err
	}
	// go test removes its work directory after all repetitions have finished.
	binDir := filepath.Dir(testImage)
	build := exec.Command("go", "install", "./cmd/host")
	build.Dir = ".."
	build.Env = append(os.Environ(), "GOBIN="+binDir)
	if output, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build host: %w\n%s", err, output)
	}
	return filepath.Join(binDir, "host"), nil
})

func testHostBinary(test *testing.T) string {
	test.Helper()
	binary, err := buildTestHost()
	if err != nil {
		test.Fatal(err)
	}
	return binary
}

func TestHostBinaryLifecycle(test *testing.T) {
	binary := testHostBinary(test)
	ctx, cancel := context.WithTimeout(test.Context(), time.Minute)
	defer cancel()
	pool := storetest.New(test, `INSERT INTO public.tenants (id, region, name) VALUES ('lisbon', 'eu-central', 'Lisbon')`)
	admin := storetest.Admin(test, pool)
	gate, checked := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	pubsub := hostPubSub(test, gate, checked)
	broker := hostKafka(test, nil, "rebalance")
	issuer, token, audit := hostHTTP(test, "read", "day-rate-event:audit")
	env := hostEnvironment(test, pool, "", issuer, pubsub.Addr, broker.Addr(), nil, nil)
	first := startHost(test, ctx, binary, env, "parking-first")
	select {
	case <-checked:
	case <-first.done:
		test.Fatalf("host exited before checking subscriptions: %v", first.exit)
	case <-ctx.Done():
		test.Fatalf("host did not check subscriptions: %v", ctx.Err())
	}
	if status := first.status(test, ctx, "/readyz", ""); status != http.StatusServiceUnavailable {
		test.Fatalf("readiness during subscription startup = %d, want 503", status)
	}
	release()
	waitHost(test, ctx, "first readiness", func() bool {
		return first.status(test, ctx, "/readyz", "") == http.StatusOK
	})
	checkRoute := func(host *runningHost) {
		test.Helper()
		if status := host.status(test, ctx, "/cities/lisbon/facilities", token); status != http.StatusOK {
			test.Fatalf("facilities route = %d, want 200", status)
		}
	}
	checkRoute(first)
	const rejected = `{"id":"promotion-joined","type":"promotion.joined","promotionId":"weekend-parking"}`
	if _, err := pubsub.GServer.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    "projects/parking/topics/promotion.events",
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte(rejected)}},
	}); err != nil {
		test.Fatal(err)
	}
	waitHost(test, ctx, "promotion dead letter", func() bool {
		for _, message := range pubsub.Messages() {
			if message.Topic == "projects/parking/topics/parking-dead" && string(message.Data) == rejected {
				return true
			}
		}
		return false
	})
	checkLeader := func(name string) {
		test.Helper()
		waitHost(test, ctx, "River leader "+name, func() bool {
			var id string
			err := admin.QueryRow(ctx, "SELECT leader_id FROM public.river_leader").Scan(&id)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				test.Fatal(err)
			}
			return id == name
		})
	}
	checkLeader("parking-first")

	stageRelay(test, ctx, pool, 3)
	requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 1, 3, 1}, true)
	first.stop(test, syscall.SIGKILL)

	second := startHost(test, ctx, binary, env, "parking-restarted")
	waitHost(test, ctx, "restarted readiness", func() bool {
		return second.status(test, ctx, "/readyz", "") == http.StatusOK
	})
	checkRoute(second)
	requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 1, 3, 1}, false)
	if err := postgres.New(pool).Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		for _, sink := range []string{"audit", "zone-rebalance"} {
			if err := tx.(platform.OutboxTx).InsertDelivery(ctx, platform.Delivery{
				ID: "day-rate-" + sink, MessageID: "day-rate-event", Sink: sink,
			}, 3); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		test.Fatal(err)
	}
	requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 1, 3, 3}, true)
	checkLeader("parking-restarted")
	second.stop(test, syscall.SIGTERM)
	var leader string
	if err := admin.QueryRow(ctx, "SELECT leader_id FROM public.river_leader").Scan(&leader); !errors.Is(err, pgx.ErrNoRows) {
		test.Errorf("River leader after SIGTERM = %q, error = %v, want no leader", leader, err)
	}
	requireRelayState(test, ctx, pool, relayState{"sent", "", "completed", 1, 3, 3}, false)
	var pushed int
	for _, message := range pubsub.Messages() {
		if message.Topic == "projects/parking/topics/tariff-changes" {
			pushed++
			if string(message.Data) != fanoutBody {
				test.Errorf("Pub/Sub tariff delivery = %q, want %q", message.Data, fanoutBody)
			}
		}
	}
	if pushed != 1 {
		test.Errorf("Pub/Sub tariff deliveries = %d, want 1", pushed)
	}
	if count := audit.Load(); count != 1 {
		test.Errorf("audit HTTP requests = %d, want 1", count)
	}
	var produced int
	for _, exchange := range broker.History() {
		if _, ok := exchange.Request.(*sarama.ProduceRequest); ok {
			produced++
		}
	}
	if produced != 1 {
		test.Errorf("Kafka produce requests = %d, want 1", produced)
	}
}

func hostKafka(test *testing.T, listener net.Listener, topic string) *sarama.MockBroker {
	test.Helper()
	var broker *sarama.MockBroker
	if listener == nil {
		broker = sarama.NewMockBroker(test, 1)
	} else {
		broker = sarama.NewMockBrokerListener(test, 1, listener)
	}
	test.Cleanup(broker.Close)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(test).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: 0, MaxVersion: 3}, {ApiKey: 3, MaxVersion: 4}, {ApiKey: 18, MaxVersion: 3},
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(test).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(topic, 0, broker.BrokerID()),
		"ProduceRequest":  sarama.NewMockProduceResponse(test).SetError(topic, 0, sarama.ErrNoError),
	})
	return broker
}

func hostEnvironment(test *testing.T, pool *pgxpool.Pool, database, issuer, pubsub, broker string, services, intervals map[string]string) []string {
	test.Helper()
	flags := test.TempDir()
	data := `{"event-surcharge":{"variations":{"disabled":false},"defaultRule":{"variation":"disabled"}}}`
	if err := os.WriteFile(filepath.Join(flags, "dataset.json"), []byte(data), 0o600); err != nil {
		test.Fatal(err)
	}
	flagsURL := (&url.URL{Scheme: "file", Path: flags}).String()
	config := pool.Config().ConnConfig
	host, port := config.Host, strconv.Itoa(int(config.Port))
	if database != "" {
		var err error
		host, port, err = net.SplitHostPort(database)
		if err != nil {
			test.Fatal(err)
		}
	}
	query := url.Values{
		"host": {host}, "port": {port}, "sslmode": {"disable"},
		"role": {"service_contracts_app"},
	}
	dsn := (&url.URL{Scheme: "postgres", User: url.UserPassword(config.User, config.Password), Path: "/" + config.Database, RawQuery: query.Encode()}).String()
	settings := func(name string, defaults, overrides map[string]string) string {
		for key, value := range overrides {
			defaults[key] = value
		}
		body, err := json.Marshal(defaults)
		if err != nil {
			test.Fatal(err)
		}
		return name + "=" + string(body)
	}
	return []string{
		"SC_LISTEN_ADDR=127.0.0.1:0", "SC_DATABASE_URL=" + dsn, "SC_REGION=eu-central", "SC_ENVIRONMENT=test",
		"SC_JWKS_URL=" + issuer + "/jwks", "SC_JWT_ISSUER=" + issuer, "SC_JWT_AUDIENCE=parking",
		"SC_PUSH_JWKS_URL=" + issuer + "/jwks", "SC_PUSH_ISSUER=" + issuer, "SC_PUSH_AUDIENCE=parking-push", "SC_PUSH_ORIGINS=parking",
		settings("SC_SERVICES", map[string]string{"parking-audit": issuer, "loyalty-rules": issuer, "optimizer": issuer}, services),
		"SC_CLIENT_ID=parking", "SC_CLIENT_SECRET=local-secret", "SC_TOKEN_URL=" + issuer + "/token",
		fmt.Sprintf(`SC_BUCKETS={"flags":{"url":%q,"scope":"region"},"results":{"url":"mem://","scope":"tenant"}}`, flagsURL),
		"SC_PUBSUB_PROJECT=parking", "SC_DEAD_LETTER_TOPIC=parking-dead", "PUBSUB_EMULATOR_HOST=" + pubsub,
		"SC_KAFKA_BROKERS=" + broker, `SC_TOPICS={"tariffChanges":"tariff-changes"}`,
		`SC_PARTNERS={}`, `SC_FEATURES={}`, `SC_CRON={}`,
		settings("SC_INTERVALS", map[string]string{
			"retainSent": "24h", "alertAfter": "1h", "alertEvery": "1h", "flags": "1s",
			sampleSizeQueue + ".sweep": "1h", sampleSizeQueue + ".poll": "1h",
			"optimize-zone-rates.sweep": "1h", "rebalance-zone-prices.sweep": "1h",
		}, intervals),
		"SC_JOB_TIMEOUT=20s", "SC_SHUTDOWN_TIMEOUT=10s",
	}
}

func TestHostBinaryDependencies(test *testing.T) {
	for _, check := range []struct {
		target    string
		command   *exec.Cmd
		forbidden []string
	}{
		{"./cmd/host", exec.CommandContext(test.Context(), "go", "list", "-deps", "./cmd/host"),
			[]string{"testing", "platform/fake", "platform/storetest"}},
		{"./platform/host", exec.CommandContext(test.Context(), "go", "list", "-f", "{{range .Imports}}{{println .}}{{end}}", "./platform/host"),
			[]string{"features", "services", "service", "lib", "flags", "store/tables"}},
	} {
		check.command.Dir = ".."
		output, err := check.command.Output()
		if err != nil {
			test.Fatalf("list %s: %v", check.target, err)
		}
		for _, path := range strings.Fields(string(output)) {
			relative := strings.TrimPrefix(path, "github.com/fernandocamargo/contracts-experiment/service-contracts/")
			for _, name := range check.forbidden {
				if relative == name || strings.HasPrefix(relative, name+"/") {
					test.Errorf("%s imports %s", check.target, path)
				}
			}
		}
	}
}

func TestConfiguredOptimizer(test *testing.T) {
	deps := platform.Dependencies{Deployment: platform.Deployment{Services: map[string]string{
		"optimizer": "https://optimizer.parking.example",
	}}}
	deps.Credentials = platform.FixedCredentials(&oauth2.Token{AccessToken: "parking-token"})
	handles, err := app.ConfiguredServices(deps)
	if err != nil || handles.Optimizer == nil {
		test.Fatalf("optimizer handle is nil = %t, error = %v", handles.Optimizer == nil, err)
	}
	deps.Credentials = nil
	if _, err := app.Build(deps); err == nil || !strings.Contains(err.Error(), "configure optimizer: optimizer requires credentials") {
		test.Errorf("configured optimizer without credentials gave %v", err)
	}
}

type runningHost struct {
	command *exec.Cmd
	base    string
	log     *bytes.Buffer
	done    chan struct{}
	exit    error
}

func startHost(test *testing.T, ctx context.Context, binary string, env []string, name string) *runningHost {
	test.Helper()
	command := exec.CommandContext(ctx, binary)
	command.Env = append(append(os.Environ(), env...), "SC_HOST_NAME="+name)
	log := new(bytes.Buffer)
	command.Stderr = log
	stdout, err := command.StdoutPipe()
	if err != nil {
		test.Fatal(err)
	}
	if startError := command.Start(); startError != nil {
		test.Fatal(startError)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	address, ok := strings.CutPrefix(strings.TrimSpace(line), "listening ")
	if err != nil || !ok {
		_ = command.Process.Kill()
		_ = command.Wait()
		test.Fatalf("host listen line = %q, error = %v\n%s", line, err, log)
	}
	host := &runningHost{command: command, base: "http://" + address, log: log, done: make(chan struct{})}
	go func() {
		host.exit = command.Wait()
		close(host.done)
	}()
	test.Cleanup(func() {
		_ = command.Process.Kill()
		<-host.done
		if test.Failed() && log.Len() > 0 {
			test.Logf("%s host:\n%s", name, log)
		}
	})
	return host
}

func (host *runningHost) status(test *testing.T, ctx context.Context, path, token string) int {
	test.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, host.base+path, nil)
	if err != nil {
		test.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		test.Fatalf("%s: %v", path, err)
	}
	_ = response.Body.Close()
	return response.StatusCode
}

func (host *runningHost) stop(test *testing.T, signal syscall.Signal) {
	test.Helper()
	if err := host.command.Process.Signal(signal); err != nil {
		test.Fatal(err)
	}
	<-host.done
	err := host.exit
	var exit *exec.ExitError
	if signal == syscall.SIGKILL && errors.As(err, &exit) && exit.Sys().(syscall.WaitStatus).Signal() == signal {
		return
	}
	if err != nil || signal == syscall.SIGKILL {
		test.Fatalf("host exit after %s = %v\n%s", signal, err, host.log)
	}
}

func waitHost(test *testing.T, ctx context.Context, event string, observed func() bool) {
	test.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !observed() {
		select {
		case <-ctx.Done():
			test.Fatalf("waiting for %s: %v", event, ctx.Err())
		case <-ticker.C:
		}
	}
}

type hostSubscriptionGate func()

func (gate hostSubscriptionGate) React(any) (bool, any, error) {
	gate()
	return false, nil, nil
}

func hostPubSub(test *testing.T, gate <-chan struct{}, checked chan struct{}) *pstest.Server {
	test.Helper()
	notify := sync.OnceFunc(func() { close(checked) })
	server := pstest.NewServer(pstest.ServerReactorOption{FuncName: "GetSubscription", Reactor: hostSubscriptionGate(func() {
		notify()
		<-gate
	})})
	test.Cleanup(func() {
		if err := server.Close(); err != nil {
			test.Error(err)
		}
	})
	const project = "projects/parking"
	for _, name := range []string{"tariff-changes", "parking-dead", "pilot.promotion-history", "promotion.events", "zone-rebalance.completed"} {
		topic := project + "/topics/" + name
		if _, err := server.GServer.CreateTopic(test.Context(), &pubsubpb.Topic{Name: topic}); err != nil {
			test.Fatal(err)
		}
		if name == "pilot.promotion-history" || name == "promotion.events" || name == "zone-rebalance.completed" {
			if _, err := server.GServer.CreateSubscription(test.Context(), &pubsubpb.Subscription{Name: project + "/subscriptions/" + name, Topic: topic}); err != nil {
				test.Fatal(err)
			}
		}
	}
	return server
}

func hostHTTP(test *testing.T, grant, auditID string) (string, string, *atomic.Int64) {
	test.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		test.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jwks", func(writer http.ResponseWriter, _ *http.Request) {
		encode := base64.RawURLEncoding.EncodeToString
		platform.WriteJSON(writer, http.StatusOK, map[string][]map[string]string{"keys": {{
			"kty": "EC", "crv": "P-256", "kid": "parking", "use": "sig", "alg": "ES256",
			"x": encode(key.X.FillBytes(make([]byte, 32))), "y": encode(key.Y.FillBytes(make([]byte, 32))),
		}}})
	})
	auditToken := factory.NewID()
	mux.HandleFunc("POST /token", func(writer http.ResponseWriter, _ *http.Request) {
		platform.WriteJSON(writer, http.StatusOK, map[string]string{"access_token": auditToken, "token_type": "Bearer"})
	})
	audit := new(atomic.Int64)
	mux.HandleFunc("POST /events", func(writer http.ResponseWriter, request *http.Request) {
		if token, id := request.Header.Get("Authorization"), request.Header.Get("Idempotency-Key"); token != "Bearer "+auditToken || id == "" || (auditID != "" && id != auditID) {
			test.Errorf("audit token present = %t and idempotency key = %q, want authorized audit request with key %q", token != "", id, auditID)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		audit.Add(1)
		writer.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	test.Cleanup(server.Close)
	signed := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": server.URL, "aud": "parking", "sub": "parking-operator", "exp": time.Now().Add(time.Hour).Unix(),
		"tenant_grants": map[string][]string{"lisbon": {grant}},
	})
	signed.Header["kid"] = "parking"
	token, err := signed.SignedString(key)
	if err != nil {
		test.Fatal(err)
	}
	return server.URL, token, audit
}
