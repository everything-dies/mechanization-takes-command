package changedailycap_test

import (
	"net/http"
	"testing"

	changedailycap "github.com/everything-dies/mechanization-takes-command/features/change-daily-cap"
	"github.com/everything-dies/mechanization-takes-command/features/check"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
)

func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

func TestAStaleDailyCapIsRefusedAndNoUpdateIsLost(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	check.Tariff(test, deps, "lisbon")
	service := check.Start(test, deps, changedailycap.NewService)
	ctx := test.Context()
	const path = "/tariffs/central/daily-cap"
	const firstCap = `{"dailyCap":1200}`
	if response := check.Request(ctx, service, http.MethodPatch, path, "officer", firstCap); response.Code != http.StatusPreconditionRequired {
		test.Fatalf("missing If-Match: %d", response.Code)
	}
	first := check.Request(ctx, service, http.MethodPatch, path, "officer", firstCap, [2]string{"If-Match", `"1"`})
	if first.Code != http.StatusOK || first.Header().Get("ETag") != `"2"` {
		test.Fatalf("first update: %d %s %v", first.Code, first.Body, first.Header())
	}
	if response := check.Request(ctx, service, http.MethodPatch, path, "officer", `{"dailyCap":1500}`, [2]string{"If-Match", `"1"`}); response.Code != http.StatusPreconditionFailed {
		test.Fatalf("stale cap: %d", response.Code)
	}
	statuses := make(chan int, 10)
	begin := make(chan struct{})
	for range cap(statuses) {
		go func() {
			<-begin
			statuses <- check.Request(ctx, service, http.MethodPatch, path, "officer", `{"dailyCap":1800}`, [2]string{"If-Match", `"2"`}).Code
		}()
	}
	close(begin)
	won := 0
	for range cap(statuses) {
		switch status := <-statuses; status {
		case http.StatusOK:
			won++
		case http.StatusPreconditionFailed:
		default:
			test.Errorf("competing update: %d", status)
		}
	}
	if won != 1 {
		test.Fatalf("%d updates won", won)
	}
	if response := check.Request(ctx, service, http.MethodPatch, path, "other-city", firstCap, [2]string{"If-Match", `"3"`}); response.Code != http.StatusNotFound {
		test.Fatalf("cross-city write: %d", response.Code)
	}
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		tariff, err := tables.Tariffs.Get(ctx, tx, "central")
		if !tariff.DailyCap.Valid || tariff.DailyCap.Int64 != 1800 || tariff.Version != 3 {
			test.Errorf("stored cap and version: %+v, %d", tariff.DailyCap, tariff.Version)
		}
		return err
	})
}
