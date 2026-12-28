package notes_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"example.com/minimal-app/service"
	"example.com/minimal-app/store/tables"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
)

var migrations = os.DirFS("store/migrations")

func TestMain(m *testing.M) { storetest.Run(m, migrations) }

func TestCreateNote(t *testing.T) {
	ctx := t.Context()
	pool := storetest.New(t, `INSERT INTO public.tenants (id, name, region)
		VALUES ('east', 'East', 'one'), ('west', 'West', 'one')`)
	var version, postgis string
	if err := pool.QueryRow(ctx, "SELECT current_setting('server_version'), postgis_lib_version()").Scan(&version, &postgis); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(version, "17.") || !strings.HasPrefix(postgis, "3.5.") {
		t.Fatalf("unexpected PostgreSQL %s, PostGIS %s", version, postgis)
	}
	db := postgres.New(pool, postgres.WithMigrations(migrations))
	svc, err := service.NewService(platform.Dependencies{
		Store: db, Clock: fake.NewClock(), Logger: &fake.Logger{},
		Tokens: fake.Tokens{"writer": {UserID: "sam", Tenant: "east", Grants: map[string][]string{"east": {"write"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Stop(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(svc.HTTP)
	defer server.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/notes", strings.NewReader(`{"body":"hello"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer writer")
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result struct{ ID, Body string }
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || resp.StatusCode != http.StatusCreated || result.ID == "" || result.Body != "hello" {
		t.Fatalf("POST /notes returned %d %+v, decode error %v", resp.StatusCode, result, err)
	}

	read := func(tenant string) error {
		return db.Transaction(ctx, platform.TxOptions{Tenant: tenant, ReadOnly: true}, func(tx platform.Tx) error {
			row, err := tables.Notes.Get(ctx, tx, result.ID)
			if err == nil && (row.Tenant != tenant || row.Body != "hello" || row.Version != 1) {
				t.Errorf("unexpected note %+v", row)
			}
			return err
		})
	}
	if err := read("east"); err != nil {
		t.Fatal(err)
	}
	if err := read("west"); !errors.Is(err, platform.ErrNotFound) {
		t.Fatalf("cross-tenant read returned %v, want not found", err)
	}
	t.Logf("PostgreSQL %s, PostGIS %s. POST /notes 201, committed read OK, cross-tenant read denied.", version, postgis)
}
