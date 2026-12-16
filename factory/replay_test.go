package factory

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
)

func TestReplayBelongsToThePrincipalBeforeAnyContract(test *testing.T) {
	database := newPostgresStore(test)
	dependencies := platform.Dependencies{Store: database, Clock: fake.NewClock(), Logger: &fake.Logger{}, Tokens: fake.Tokens{
		"officer":       {Tenant: "lisbon", UserID: "ana"},
		"colleague":     {Tenant: "lisbon", UserID: "bruno"},
		"partner":       {Tenant: "lisbon", Partner: "ana"},
		"partner-other": {Tenant: "lisbon", Partner: "bruno"},
		"partner-new":   {Tenant: "lisbon", Partner: "ana", UserID: "rotated"},
	}}
	preparations, work := 0, 0
	validate := func(struct{}) error { preparations++; return nil }
	same := func(input struct{}) any { preparations++; return input }
	endpoint := Endpoint[struct{}, struct{}, string]{
		Name: "approve", Route: "POST /approval", Idempotent: true, Validate: validate, Same: same,
		Authorize: func(platform.Identity, struct{}, struct{}) error { preparations++; return nil },
		Steps:     func(context.Context, Env, struct{}, struct{}) (string, error) { work++; return "approved", nil },
	}
	saga := SagaEndpoint[struct{}, struct{}, string]{
		Name: "activate", Route: "POST /promotion", Deadline: time.Minute, Validate: validate, Same: same,
		Authorize: func(platform.Identity, struct{}) error { preparations++; return nil },
		Begin:     func(platform.Identity, struct{}) struct{} { preparations++; return struct{}{} },
		Steps:     []Step[struct{}]{{Name: "plan", Do: func(context.Context, *struct{}) error { work++; return nil }}},
		Finish:    func(context.Context, Env, string, struct{}) (string, error) { work++; return "active", nil },
	}
	service, err := Build(dependencies, func(runtime *Runtime, service *Service) error {
		return errors.Join(Serve(runtime, service, endpoint), ServeSaga(runtime, service, saga))
	})
	if err != nil {
		test.Fatal(err)
	}
	startTestService(test, service)
	for _, route := range []struct {
		path, owner, replay string
		others              []string
		status, work        int
	}{
		{"/approval", "officer", "officer", []string{"colleague", "partner"}, http.StatusOK, 1},
		{"/promotion", "partner", "partner-new", []string{"officer", "partner-other"}, http.StatusCreated, 2},
	} {
		first := tenantRequest(test, service, http.MethodPost, route.path, route.owner)
		if first.Code != route.status {
			test.Fatalf("%s first response: %d %s", route.path, first.Code, first.Body)
		}
		before := preparations
		for _, other := range route.others {
			response := tenantRequest(test, service, http.MethodPost, route.path, other)
			if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "this principal") ||
				preparations != before {
				test.Fatalf("%s for %s: %d %s, preparation calls %d, want %d", route.path, other, response.Code, response.Body, preparations, before)
			}
		}
		replay := tenantRequest(test, service, http.MethodPost, route.path, route.replay)
		if replay.Code != first.Code || replay.Body.String() != first.Body.String() || work != route.work {
			test.Fatalf("%s replay: %d %s, work calls %d, want %d", route.path, replay.Code, replay.Body, work, route.work)
		}
		work = 0
	}
}
