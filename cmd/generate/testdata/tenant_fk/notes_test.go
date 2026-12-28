package sqlc

import (
	_ "embed"
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed 00046_notes.sql
var migration string

func TestMain(tests *testing.M) { storetest.Run(tests) }

func TestNoteCity(test *testing.T) {
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)
	ctx := test.Context()
	if _, err := admin.Exec(ctx, migration); err != nil {
		test.Fatal(err)
	}
	_, err := admin.Exec(ctx, "INSERT INTO public.notes (tenant,id) VALUES ('porto','1')")
	var violation *pgconn.PgError
	if !errors.As(err, &violation) || violation.Code != "23503" {
		test.Fatalf("unknown tenant: %v", err)
	}
	if _, err = admin.Exec(ctx, `INSERT INTO public.tenants (id,region,name) VALUES ('porto','west','Porto');
		INSERT INTO public.notes (tenant,id) VALUES ('porto','1')`); err != nil {
		test.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		test.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = tx.Exec(ctx, "SET LOCAL app.tenant='porto'"); err != nil {
		test.Fatal(err)
	}
	if name, err := New(tx).NoteCity(ctx, "1"); err != nil || name != "Porto" {
		test.Fatalf("NoteCity = %q, %v", name, err)
	}
}
