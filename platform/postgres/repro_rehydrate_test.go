package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform/repro"
	"github.com/jackc/pgx/v5"
)

type reproExecutor struct{ conn *pgx.Conn }

func (e reproExecutor) Exec(ctx context.Context, sql string) error {
	_, err := e.conn.Exec(ctx, sql)
	return err
}

func TestReproRehydratePostgres17(t *testing.T) {
	url := os.Getenv("STORETEST_DATABASE_URL")
	if url == "" {
		t.Skip("STORETEST_DATABASE_URL not set")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var version int
	err = conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::integer").Scan(&version)
	if err != nil || version < 170000 || version >= 180000 {
		t.Fatalf("PostgreSQL 17 required: %d %v", version, err)
	}
	_, err = conn.Exec(ctx, `CREATE TEMP TABLE repro_tenants (tenant_id uuid PRIMARY KEY, cpf text);
CREATE TEMP TABLE repro_cases (case_id uuid PRIMARY KEY, tenant_id uuid REFERENCES repro_tenants(tenant_id), email text, clinical_note text)`)
	if err != nil {
		t.Fatal(err)
	}
	tenant := "aaaaaaaa-1111-2222-3333-444444444444"
	id := "bbbbbbbb-1111-2222-3333-444444444444"
	secrets := []string{"123.456.789-00", "person@example.com", "private medical information"}
	b := repro.Bundle{Version: 1, Method: "GET", Path: "/v1/cases/" + id + "/escalate",
		Request: repro.HTTPMessage{Body: json.RawMessage(fmt.Sprintf(`{"case_id":%q,"tenant_id":%q}`, id, tenant))},
		Tables: map[string][]map[string]any{
			"repro_tenants": {{"tenant_id": tenant, "cpf": secrets[0]}},
			"repro_cases":   {{"case_id": id, "tenant_id": tenant, "email": secrets[1], "clinical_note": secrets[2]}},
		}}
	policy := repro.Policy{PseudonymizeClasses: []string{"identity"}, RedactClasses: []string{"restricted"}, FieldClasses: map[string]string{
		"tenant_id": "identity", "case_id": "identity", "cpf": "identity", "email": "identity", "clinical_note": "restricted",
	}}
	clean, err := repro.Sanitize(b, policy)
	if err != nil {
		t.Fatal(err)
	}
	err = repro.Rehydrate(ctx, reproExecutor{conn}, clean, repro.SQLOptions{TableOrder: []string{"repro_tenants", "repro_cases"}})
	if err != nil {
		t.Fatal(err)
	}
	pathID := strings.Split(clean.Path, "/")[3]
	var rows string
	err = conn.QueryRow(ctx, `SELECT row_to_json(t)::text || row_to_json(c)::text FROM repro_tenants t JOIN repro_cases c ON c.tenant_id = t.tenant_id WHERE c.case_id = $1::uuid`, pathID).Scan(&rows)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range append(secrets, tenant, id) {
		if strings.Contains(rows, secret) {
			t.Fatalf("raw value %q in rows: %s", secret, rows)
		}
	}
}
