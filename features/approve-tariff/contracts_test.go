package approvetariff_test

import (
	"context"
	"net/http"
	"testing"

	approvetariff "github.com/everything-dies/mechanization-takes-command/features/approve-tariff"
	"github.com/everything-dies/mechanization-takes-command/features/check"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

const path = "/tariff-approvals/central"
const body = `{"hourly":5000}`

func TestTheTariffApprovalRequestPipeline(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	seedProposal(test, deps.Store)
	service := check.Start(test, deps, approvetariff.NewService)
	for _, scenario := range []struct {
		name, token, body, key string
		status                 int
	}{
		{"no token", "", body, "key", http.StatusUnauthorized},
		{"wrong role", "observer", body, "key", http.StatusForbidden},
		{"not the assigned officer", "colleague", body, "key", http.StatusForbidden},
		{"wrong type", "officer", `{"hourly":"lots"}`, "key", http.StatusBadRequest},
		{"invalid rate", "officer", `{"hourly":0}`, "key", http.StatusBadRequest},
		{"no key", "officer", body, "", http.StatusBadRequest},
		{"another city", "other-city", body, "key", http.StatusNotFound},
	} {
		response := check.Request(test.Context(), service, http.MethodPost, path, scenario.token, scenario.body, [2]string{"Idempotency-Key", scenario.key})
		if response.Code != scenario.status {
			test.Errorf("%s: %d %s", scenario.name, response.Code, response.Body)
		}
	}
}

func TestTheSameKeyApprovesATariffOnce(test *testing.T) {
	pool := storetest.New(test)
	deps := check.Dependencies(pool)
	seedProposal(test, deps.Store)
	service := check.Start(test, deps, approvetariff.NewService)
	ctx := test.Context()
	key := [2]string{"Idempotency-Key", "key"}
	trace := [2]string{platform.TraceHeader, "trace-7"}
	type answer struct {
		status int
		body   string
		trace  string
	}
	answers := make(chan answer, 10)
	begin := make(chan struct{})
	for range cap(answers) {
		go func() {
			<-begin
			result := check.Request(ctx, service, http.MethodPost, path, "officer", body, key, trace)
			answers <- answer{result.Code, result.Body.String(), result.Header().Get(platform.TraceHeader)}
		}()
	}
	close(begin)
	first := <-answers
	for range cap(answers) - 1 {
		if next := <-answers; next != first {
			test.Errorf("replayed response %+v differs from %+v", next, first)
		}
	}
	if first.status != http.StatusCreated || first.trace != trace[1] {
		test.Fatalf("first response: %+v", first)
	}
	if response := check.Request(ctx, service, http.MethodPost, path, "colleague", body, key); response.Code != http.StatusConflict {
		test.Fatalf("another officer's replay: %d %s", response.Code, response.Body)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		var proposal approvetariff.Resource
		version, err := tx.Get("tariff_approvals", "central", &proposal)
		if version != 2 || proposal.Hourly != 5000 {
			test.Errorf("approval version %d, hourly rate %d", version, proposal.Hourly)
		}
		return err
	})
	if messages := check.Outbox(test, pool, "tariff.approved"); len(messages) != 1 || messages[0].TraceID != trace[1] {
		test.Fatalf("approval outbox: %+v", messages)
	}
	if response := check.Request(ctx, service, http.MethodPost, path, "officer", `{"hourly":10}`, key); response.Code != http.StatusUnprocessableEntity {
		test.Fatalf("changed request under the same key: %d %s", response.Code, response.Body)
	}
}

func seedProposal(test *testing.T, database platform.Store) {
	test.Helper()
	check.Transaction(test, database, "lisbon", func(tx platform.Tx) error {
		_, err := tx.Put("tariff_approvals", "central", approvetariff.Resource{Officer: "ana"}, platform.Absent)
		return err
	})
}

func TestTariffApprovalRefusesReassignedOfficer(test *testing.T) {
	pool := storetest.New(test)
	deps := check.Dependencies(pool)
	database := postgres.New(pool)
	seedProposal(test, database)
	ctx := test.Context()
	reassigned := false
	deps.Store = reassignBeforeLock{Store: database, reassign: func() error {
		err := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(tx platform.Tx) error {
			if err := tx.Lock("tariff_approvals", "central"); err != nil {
				return err
			}
			_, err := tx.Put("tariff_approvals", "central", approvetariff.Resource{Officer: "bruno"}, 1)
			return err
		})
		reassigned = err == nil
		return err
	}}
	service := check.Start(test, deps, approvetariff.NewService)
	response := check.Request(ctx, service, http.MethodPost, path, "officer", body, [2]string{"Idempotency-Key", "reassignment"})
	if !reassigned || response.Code != http.StatusForbidden {
		test.Fatalf("reassigned = %v, approval = %d %s", reassigned, response.Code, response.Body)
	}
	check.Transaction(test, database, "lisbon", func(tx platform.Tx) error {
		var proposal approvetariff.Resource
		version, err := tx.Get("tariff_approvals", "central", &proposal)
		if err == nil && (version != 2 || proposal.Officer != "bruno" || proposal.Hourly != 0) {
			test.Errorf("proposal after refused approval = %+v, version %d", proposal, version)
		}
		return err
	})
	for _, topic := range []string{"audit", "tariff.approved"} {
		if messages := check.Outbox(test, pool, topic); len(messages) != 0 {
			test.Errorf("refused approval staged %s messages: %+v", topic, messages)
		}
	}
}

type reassignBeforeLock struct {
	*postgres.Store
	reassign func() error
}

func (store reassignBeforeLock) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	return store.Store.Transaction(ctx, options, func(tx platform.Tx) error {
		return work(reassigningTx{Tx: tx, reassign: store.reassign})
	})
}

type reassigningTx struct {
	platform.Tx
	reassign func() error
}

func (tx reassigningTx) Lock(table, key string) error {
	if table == "tariff_approvals" && key == "central" {
		if err := tx.reassign(); err != nil {
			return err
		}
	}
	return tx.Tx.Lock(table, key)
}
