package factory

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

func TestThePipelineOrder(test *testing.T) {
	// Section 3.4 stages still to come:
	// M3: HMAC and replay protection, Parse, and Format.
	// M5: durable Process admission with a status route.
	// M7: the audit record and per-request metrics (N-16).
	pool := storetest.New(test)
	database := postgres.New(pool)
	if err := database.Transaction(test.Context(), platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
		_, err := tx.Put("tariffs", "central", "Central", platform.Absent)
		return err
	}); err != nil {
		test.Fatal(err)
	}
	var stages []string
	record := func(stage string) { stages = append(stages, stage) }
	deps := platform.Dependencies{
		Clock:    fake.NewClock(),
		Tokens:   pipelineTokens{},
		Partners: pipelinePartners{},
		Store:    pipelineStore{database},
		Logger:   pipelineLogger{},
	}
	type input struct{ Hourly int }
	type output struct {
		Name    string `json:"name"`
		Summary bool   `json:"summary,omitempty"`
	}
	endpoint := Endpoint[input, string, output]{
		Name: "tariff", Route: "POST /tariffs/{id}", Roles: []string{"pricing-officer"},
		Tenant: TenantSource{From: "partner"}, Permission: "write",
		Allowance: &Allowance{Rate: 1, Burst: 1},
		Resource:  &Source{Table: "tariffs", Param: "id"}, Idempotent: true,
		Validate: func(value input) error {
			record("Validate")
			if value.Hourly != 10 {
				return platform.FieldError{Field: "hourly", Message: "must be decoded before validation"}
			}
			return nil
		},
		Restrict: func(Flags, input) error { record("Restrict"); return nil },
		Same:     func(value input) any { record("Same"); return value },
		Authorize: func(caller platform.Identity, tariff string, _ input) error {
			record("resource Authorize")
			if caller.Tenant != "lisbon" || tariff != "Central" {
				return Forbidden("authorization requires the resolved city and its tariff")
			}
			return nil
		},
		Steps: func(_ context.Context, env Env, tariff string, _ input) (output, error) {
			record("work")
			return output{Name: tariff}, env.Publish("tariff.checked", tariff)
		},
	}

	// Optional and Process have separate routes because neither can use idempotency.
	optional := endpoint
	optional.Name, optional.Route = "optional", "POST /optional"
	optional.Idempotent, optional.Resource, optional.Allowance = false, nil, nil
	optional.Authorize = func(platform.Identity, string, input) error { record("Authorize"); return nil }
	optional.Optional = func(_ context.Context, _ Services, _ string, _ input, result *output) error {
		record("Optional")
		result.Summary = true
		return nil
	}
	background := optional
	background.Name, background.Route = "background", "POST /background"
	background.Optional, background.Steps = nil, nil
	background.Capacity = &Capacity{Waiting: 1, Workers: 1}
	processed := make(chan error, 1)
	background.Process = func(ctx context.Context, env Env, value input) error {
		var err error
		if env.Caller.Tenant != "lisbon" || value.Hourly != 10 || platform.TraceID(ctx) != "trace-pipeline" {
			err = fmt.Errorf("background context: city %q, hourly %d, trace %q", env.Caller.Tenant, value.Hourly, platform.TraceID(ctx))
		}
		processed <- err
		return err
	}
	instance, err := Build(deps, func(runtime *Runtime, instance *Service) error {
		// The cache also reads the clock in its maintenance goroutine. Record the token bucket's clock.
		limiter := runtime.Limiter(endpoint.Name, endpoint.Allowance.Rate, endpoint.Allowance.Burst)
		limiter.clock = pipelineClock{deps.Clock, func() { record("rate limit") }}
		for _, route := range []Endpoint[input, string, output]{endpoint, optional, background} {
			instance.FeatureEvents[route.Name] = []string{"tariff.checked"}
			if err := Serve(runtime, instance, route); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, instance)

	send := func(path string, token string, body string, status int, want []string) string {
		test.Helper()
		stages = nil
		ctx := context.WithValue(test.Context(), pipelineKey{}, record)
		reader := pipelineReader{strings.NewReader(body), sync.OnceFunc(func() { record("decode") })}
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, path, reader)
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Idempotency-Key", "pipeline")
		request.Header.Set(platform.TraceHeader, "trace-pipeline")
		reply := pipelineReply{httptest.NewRecorder(), record, sync.OnceFunc(func() { record("trace header") })}
		instance.HTTP.ServeHTTP(reply, request)
		ownershipStage := slices.Index(stages, "idempotency ownership")
		expectedOwnershipStage := -1
		if slices.Contains(want, "Same") {
			expectedOwnershipStage = slices.Index(want, "decode")
		}
		if ownershipStage != expectedOwnershipStage {
			test.Errorf("%s (%s): ownership checked at stage %d, want %d", path, token, ownershipStage, expectedOwnershipStage)
		}
		if ownershipStage >= 0 {
			stages = slices.Delete(stages, ownershipStage, ownershipStage+1)
		}
		if reply.Code != status || reply.ResponseRecorder.Header().Get(platform.TraceHeader) != "trace-pipeline" || !slices.Equal(stages, want) {
			test.Errorf("%s (%s) returned %d %s\norder: %v\n want: %v", path, token, reply.Code, reply.Body, stages, want)
		}
		return reply.Body.String()
	}
	const requestBody = `{"hourly":10}`
	send("/tariffs/central", "officer", requestBody, http.StatusOK, []string{
		"trace header", "authentication", "tenant", "rate limit", "decode", "Validate", "Restrict", "Same",
		"transaction", "resource load", "resource Authorize", "work", "outbox", "commit", "answer", "log",
	})
	// These refusal paths make the role and permission checks observable at their boundaries.
	send("/tariffs/central", "unknown", requestBody, http.StatusUnauthorized, []string{
		"trace header", "authentication", "answer", "log",
	})
	send("/tariffs/central", "wrong-role", requestBody, http.StatusForbidden, []string{
		"trace header", "authentication", "answer", "log",
	})
	for _, token := range []string{"no-city", "no-grant"} {
		send("/tariffs/central", token, requestBody, http.StatusForbidden, []string{
			"trace header", "authentication", "tenant", "answer", "log",
		})
	}
	send("/tariffs/central", "officer", "{invalid json", http.StatusTooManyRequests, []string{
		"trace header", "authentication", "tenant", "rate limit", "answer", "log",
	})
	body := send("/optional", "officer", requestBody, http.StatusOK, []string{
		"trace header", "authentication", "tenant", "decode", "Validate", "Restrict", "Authorize",
		"transaction", "work", "outbox", "commit", "Optional", "answer", "log",
	})
	if !strings.Contains(body, `"summary":true`) {
		test.Errorf("Optional did not reach the answer: %s", body)
	}
	send("/background", "officer", requestBody, http.StatusAccepted, []string{
		"trace header", "authentication", "tenant", "decode", "Validate", "Restrict", "Authorize", "answer", "log",
	})
	wait, cancel := context.WithTimeout(test.Context(), 5*time.Second)
	defer cancel()
	select {
	case err := <-processed:
		if err != nil {
			test.Error(err)
		}
	case <-wait.Done():
		test.Error("accepted background work did not run")
	}
}

type pipelineKey struct{}

func pipelineStage(ctx context.Context, stage string) {
	if record, ok := ctx.Value(pipelineKey{}).(func(string)); ok {
		record(stage)
	}
}

type pipelineTokens struct{}

func (pipelineTokens) Verify(ctx context.Context, token string) (platform.Identity, error) {
	pipelineStage(ctx, "authentication")
	if platform.TraceID(ctx) != "trace-pipeline" || token == "unknown" {
		return platform.Identity{}, platform.ErrUnauthenticated
	}
	identity := platform.Identity{UserID: "ana", Partner: token, Roles: []string{"pricing-officer"}}
	if token == "wrong-role" {
		identity.Roles = nil
	}
	return identity, nil
}

type pipelinePartners struct{ platform.Partners }

func (pipelinePartners) Lookup(ctx context.Context, partner string) (platform.PartnerCredentials, bool, error) {
	pipelineStage(ctx, "tenant")
	found := platform.PartnerCredentials{Tenant: "lisbon", Active: true, Grants: map[string][]string{"lisbon": {"write"}}}
	switch partner {
	case "no-city":
		found.Tenant = ""
	case "no-grant":
		found.Grants = nil
	}
	return found, true, nil
}

type pipelineClock struct {
	platform.Clock
	record func()
}

func (clock pipelineClock) Now() time.Time {
	clock.record()
	return clock.Clock.Now()
}

type pipelineStore struct{ platform.Store }

func (store pipelineStore) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	if options.ReadOnly {
		pipelineStage(ctx, "idempotency ownership")
		return store.Store.Transaction(ctx, options, work)
	}
	pipelineStage(ctx, "transaction")
	err := store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		return work(pipelineTransaction{tx, ctx})
	})
	if err == nil {
		pipelineStage(ctx, "commit")
	}
	return err
}

type pipelineTransaction struct {
	platform.Tx
	ctx context.Context
}

func (tx pipelineTransaction) Get(table string, key string, value any) (int64, error) {
	if table == "tariffs" {
		pipelineStage(tx.ctx, "resource load")
	}
	return tx.Tx.Get(table, key, value)
}

func (tx pipelineTransaction) Publish(topic string, message platform.Message) error {
	pipelineStage(tx.ctx, "outbox")
	return tx.Tx.Publish(topic, message)
}

type pipelineLogger struct{}

func (pipelineLogger) Log(ctx context.Context, _ string, _ map[string]any) {
	pipelineStage(ctx, "log")
}

type pipelineReader struct {
	io.Reader
	record func()
}

func (reader pipelineReader) Read(buffer []byte) (int, error) {
	reader.record()
	return reader.Reader.Read(buffer)
}

type pipelineReply struct {
	*httptest.ResponseRecorder
	record func(string)
	header func()
}

func (reply pipelineReply) Header() http.Header {
	reply.header()
	return reply.ResponseRecorder.Header()
}

func (reply pipelineReply) WriteHeader(status int) {
	reply.record("answer")
	reply.ResponseRecorder.WriteHeader(status)
}
