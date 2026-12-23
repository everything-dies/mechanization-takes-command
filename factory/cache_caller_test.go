package factory

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestAnswerCacheStepsNeverSeeACaller(test *testing.T) {
	database := &answerTestStore{}
	endpoint := answerTestEndpoint("facilities")
	var seen []platform.Identity
	endpoint.Steps = func(_ context.Context, env Env, _ struct{}, _ struct{}) (string, error) {
		seen = append(seen, env.Caller)
		return "facilities of " + env.Caller.Tenant + "/" + env.Caller.UserID, nil
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	// Two officers of one city carry different identities. The second one gets the answer that the first one loaded.
	for _, token := range []string{"officer", "reader"} {
		reply := tenantRequest(test, service, http.MethodGet, "/facilities", token)
		if got := strings.TrimSpace(reply.Body.String()); reply.Code != http.StatusOK || got != `"facilities of lisbon/"` {
			test.Fatalf("answer for %s = %d %s", token, reply.Code, reply.Body)
		}
	}
	if got := database.transactions.Load(); got != 1 {
		test.Fatalf("transactions = %d, want 1", got)
	}
	if want := []platform.Identity{{Tenant: "lisbon"}}; !reflect.DeepEqual(seen, want) {
		test.Fatalf("Steps saw %+v, want %+v", seen, want)
	}
}

func TestAnswerCacheAuthorizesEachCaller(test *testing.T) {
	database := &answerTestStore{}
	endpoint := answerTestEndpoint("facilities")
	var authorized []string
	endpoint.Authorize = func(caller platform.Identity, _ struct{}, _ struct{}) error {
		authorized = append(authorized, caller.UserID)
		if caller.UserID == "reader" {
			return Status{http.StatusForbidden, "this officer cannot read the facilities"}
		}
		return nil
	}
	service, err := Build(answerTestDependencies(database), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	// The first request loads the answer. The others hit the cache, and Authorize still decides for each caller.
	for _, step := range []struct {
		token  string
		status int
	}{{"officer", http.StatusOK}, {"reader", http.StatusForbidden}, {"officer", http.StatusOK}, {"reader", http.StatusForbidden}} {
		if reply := tenantRequest(test, service, http.MethodGet, "/facilities", step.token); reply.Code != step.status {
			test.Fatalf("%s got %d %s, want %d", step.token, reply.Code, reply.Body, step.status)
		}
	}
	if want := []string{"officer", "reader", "officer", "reader"}; !reflect.DeepEqual(authorized, want) {
		test.Fatalf("Authorize ran for %v, want %v", authorized, want)
	}
	if got := database.transactions.Load(); got != 1 {
		test.Fatalf("transactions = %d, want 1", got)
	}
}

func TestAnswerCacheRefusesAudit(test *testing.T) {
	build := func(endpoint Endpoint[struct{}, struct{}, string]) error {
		_, err := Build(answerTestDependencies(&answerTestStore{}), func(runtime *Runtime, service *Service) error {
			return Serve(runtime, service, endpoint)
		})
		return err
	}
	for _, refused := range []struct {
		name   string
		change func(*Endpoint[struct{}, struct{}, string])
	}{
		{"settings", func(endpoint *Endpoint[struct{}, struct{}, string]) {
			endpoint.AuditSettings = AuditSettings{Action: "read-facilities"}
		}},
		{"contract", func(endpoint *Endpoint[struct{}, struct{}, string]) {
			endpoint.Audit = func(struct{}, string) Change { return Change{} }
		}},
	} {
		test.Run(refused.name, func(test *testing.T) {
			endpoint := answerTestEndpoint("facilities")
			refused.change(&endpoint)
			if err := build(endpoint); err == nil || !strings.Contains(err.Error(), "cannot record an audit") {
				test.Fatalf("Serve = %v, want a refusal of audit on a cached endpoint", err)
			}
			endpoint.Cache = nil
			if err := build(endpoint); err != nil {
				test.Fatalf("an endpoint without a cache can declare an audit: %v", err)
			}
		})
	}
}

func TestAnswerCacheRefusesBindOnSteps(test *testing.T) {
	endpoint := answerTestEndpoint("facilities")
	endpoint.Bind = func(*struct{}, *http.Request) error { return nil }
	_, err := Build(answerTestDependencies(&answerTestStore{}), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	})
	if err == nil || !strings.Contains(err.Error(), "cannot use Bind") {
		test.Fatalf("Serve = %v, want a refusal of Bind on a cached steps endpoint", err)
	}
	endpoint.Cache = nil
	if _, err := Build(answerTestDependencies(&answerTestStore{}), func(runtime *Runtime, service *Service) error {
		return Serve(runtime, service, endpoint)
	}); err != nil {
		test.Fatalf("an endpoint without a cache can use Bind: %v", err)
	}
}
