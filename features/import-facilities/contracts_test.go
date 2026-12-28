package importfacilities_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/features/check"
	importfacilities "github.com/everything-dies/mechanization-takes-command/features/import-facilities"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestFacilityImportRateLimitIsPerKeyAndRefills(test *testing.T) {
	deps, clock := imports(test)
	service := check.Start(test, deps, importfacilities.NewService)
	request := func(token string, index int) int {
		return check.Request(test.Context(), service, http.MethodPost, "/facility-imports", token, facility(index)).Code
	}
	for index := range 5 {
		if status := request("registry-one", index); status != http.StatusAccepted {
			test.Fatalf("request %d: %d", index, status)
		}
	}
	response := check.Request(test.Context(), service, http.MethodPost, "/facility-imports", "registry-one", facility(5))
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "1" {
		test.Fatalf("over the limit: %d %v", response.Code, response.Header())
	}
	if status := request("registry-two", 6); status != http.StatusAccepted {
		test.Fatalf("another key: %d", status)
	}
	clock.Advance(time.Second)
	if status := request("registry-one", 7); status != http.StatusAccepted {
		test.Fatalf("after refill: %d", status)
	}
	if status := request("officer", 8); status != http.StatusForbidden {
		test.Fatalf("without the registry role: %d", status)
	}
}

func TestAFullFacilityImportBufferRefusesAndDrains(test *testing.T) {
	deps, clock := imports(test)
	database := deps.Store
	release, unblock := context.WithCancel(test.Context())
	defer unblock()
	blocked := &blockedImport{Store: database, started: make(chan struct{}), release: release.Done()}
	deps.Store = blocked
	service := check.Start(test, deps, importfacilities.NewService)
	accepted := map[string]bool{}
	refused := 0
	for index := range 200 {
		clock.Advance(time.Second)
		response := check.Request(test.Context(), service, http.MethodPost, "/facility-imports", "registry-one", facility(index))
		switch response.Code {
		case http.StatusAccepted:
			accepted[facilityID(index)] = true
		case http.StatusServiceUnavailable:
			refused++
		default:
			test.Fatalf("import %d: %d %s", index, response.Code, response.Body)
		}
		if index == 0 {
			wait, cancel := context.WithTimeout(test.Context(), 5*time.Second)
			select {
			case <-blocked.started:
			case <-wait.Done():
				test.Error("first import never reached the worker")
			}
			cancel()
		}
	}
	unblock()
	if err := service.Stop(test.Context()); err != nil {
		test.Fatal(err)
	}
	if len(accepted) != 9 || refused != 191 {
		test.Errorf("%d accepted and %d refused out of 200", len(accepted), refused)
	}
	check.Transaction(test, database, "lisbon", func(tx platform.Tx) error {
		stored, err := tables.Facilities.Find(test.Context(), tx, store.All[tables.Facility]())
		if len(stored) != len(accepted) {
			test.Errorf("%d persisted, want %d", len(stored), len(accepted))
		}
		for _, row := range stored {
			if !accepted[row.ID] {
				test.Errorf("refused facility persisted: %s", row.ID)
			}
		}
		return err
	})
}

type blockedImport struct {
	platform.Store
	started chan struct{}
	release <-chan struct{}
	first   sync.Once
}

func (database *blockedImport) Transaction(ctx context.Context, options platform.TxOptions, work func(platform.Tx) error) error {
	database.first.Do(func() { close(database.started) })
	<-database.release
	return database.Store.Transaction(ctx, options, work)
}

func imports(test *testing.T) (platform.Dependencies, *fake.Clock) {
	test.Helper()
	pool := storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary)
VALUES ('lisbon', 'central', 'Central', ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))', 4326))`)
	deps := check.Dependencies(pool)
	tokens, ok := deps.Tokens.(fake.Tokens)
	if !ok {
		test.Fatal("the import fixture requires fake tokens")
	}
	for _, key := range []string{"registry-one", "registry-two"} {
		tokens[key] = platform.Identity{
			UserID: "registry", APIKey: key, Tenant: "lisbon", Roles: []string{"registry-importer"},
			Grants: map[string][]string{"lisbon": {"write"}},
		}
	}
	clock := fake.NewClock()
	deps.Clock = clock
	return deps, clock
}

func facilityID(index int) string { return fmt.Sprintf("garage-%d", index) }

func facility(index int) string {
	return fmt.Sprintf(`{"id":%q,"zone":"central","name":"Central garage","kind":"garage"}`, facilityID(index))
}
