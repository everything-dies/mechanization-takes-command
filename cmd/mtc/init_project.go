package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	modmodule "golang.org/x/mod/module"
)

type InitProjectOptions struct {
	Module     string
	MTCVersion string
	Dir        string
	Force      bool
}

type InitProjectResult struct {
	Created []string
	Skipped []string
}

func initProject(opts InitProjectOptions) (InitProjectResult, error) {
	var res InitProjectResult
	if err := modmodule.CheckPath(opts.Module); err != nil {
		return res, fmt.Errorf("invalid module path: %w", err)
	}
	if opts.MTCVersion == "" {
		opts.MTCVersion = "v0.10.0"
	}
	if err := modmodule.Check("github.com/everything-dies/mechanization-takes-command", opts.MTCVersion); err != nil {
		return res, fmt.Errorf("invalid mtc version: %w", err)
	}
	if opts.Dir == "" {
		opts.Dir = "."
	}
	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return res, err
	}
	root, err := os.OpenRoot(opts.Dir)
	if err != nil {
		return res, err
	}
	defer func() { _ = root.Close() }()
	targets := []struct{ name, content string }{
		{"go.mod", fmt.Sprintf("module %s\n\ngo 1.27.5\n\nrequire (\n\tgithub.com/everything-dies/mechanization-takes-command %s\n\tgithub.com/sqlc-dev/sqlc v1.31.1\n)\n\ntool (\n\tgithub.com/everything-dies/mechanization-takes-command/cmd/mtc\n\tgithub.com/sqlc-dev/sqlc/cmd/sqlc\n)\n", opts.Module, opts.MTCVersion)},
		{"generate.go", "// Package notes declares the build stages for the notes service.\npackage notes\n\n" +
			"/" + "/go:generate go tool mtc -schema store\n" +
			"/" + "/go:generate go tool sqlc generate -f store/sqlc.yaml\n" +
			"/" + "/go:generate go tool mtc -tables store\n" +
			"/" + "/go:generate go tool mtc\n"},
		{"store/migrations/00001_notes.sql", `-- +goose Up
SET LOCAL ROLE service_contracts_owner;
CREATE TABLE public.notes (
    tenant text NOT NULL DEFAULT current_setting('app.tenant', true) REFERENCES public.tenants(id),
    id text NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    body text NOT NULL,
    PRIMARY KEY (tenant, id)
);
SELECT public.tenant_table('public.notes');
ALTER TABLE public.notes FORCE ROW LEVEL SECURITY;
RESET ROLE;

-- +goose Down
DROP TABLE public.notes;
`},
		{"store/queries/note.sql", `-- name: NoteBody :one
SELECT body FROM public.notes WHERE id = $1;
`},
		{"store/sqlc.yaml", `version: "2"
sql:
  - engine: postgresql
    schema: [core-schema, migrations]
    queries: queries
    gen:
      go:
        package: sqlc
        out: internal/sqlc
        sql_package: pgx/v5
        emit_db_tags: true
        output_models_file_name: zz_models.go
        output_db_file_name: zz_queries.go
      json:
        out: tables
        filename: zz_catalog.json
`},
		{"store/shared.json", `{"shared":["tenants"]}
`},
		{"features/create-note/feature.json", `{
  "route": "POST /notes",
  "permission": "write",
  "status": 201,
  "audit": false
}
`},
		{"features/create-note/contracts.go", strings.ReplaceAll(`// Package createnote stores a note for the caller's tenant.
package createnote

import (
	"context"
	"strings"

	"example.com/minimal-app/store/tables"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

type Input struct {
	Body string `+"`"+`json:"body"`+"`"+`
}

type Output struct {
	ID   string `+"`"+`json:"id"`+"`"+`
	Body string `+"`"+`json:"body"`+"`"+`
}

func Validate(input Input) error {
	if strings.TrimSpace(input.Body) == "" {
		return platform.FieldError{Field: "body", Message: "is required"}
	}
	return nil
}

func Authorize(platform.Identity, Input) error { return nil }

func Steps(ctx context.Context, env factory.Env, input Input) (Output, error) {
	id := env.NewID()
	if _, err := tables.Notes.Put(ctx, env.Tx, tables.Note{ID: id, Body: input.Body}, platform.Absent); err != nil {
		return Output{}, err
	}
	note, err := tables.Notes.Get(ctx, env.Tx, id)
	return Output{ID: note.ID, Body: note.Body}, err
}
`, "example.com/minimal-app", opts.Module)},
		{".gitignore", `store/core-schema/
anatomy.html
bin/
`},
		{"store/migrations/migrations.go", `package migrations

import "embed"

//go:embed *.sql
var Files embed.FS
`},
		{"cmd/host/main.go", strings.ReplaceAll(`package main

import (
	"example.com/minimal-app/app"
	"example.com/minimal-app/service"
	"example.com/minimal-app/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform/host"
	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
)

func main() {
	host.Main(service.NewServiceWithServices, service.OutboxPolicies, app.ConfiguredServices, postgres.WithMigrations(migrations.Files))
}
`, "example.com/minimal-app", opts.Module)},
		{"cmd/migrate/main.go", strings.ReplaceAll(`package main

import (
	"example.com/minimal-app/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/platform/host"
)

func main() {
	host.MigrateMain(migrations.Files)
}
`, "example.com/minimal-app", opts.Module)},
		{"Dockerfile", `FROM golang:1.27.5 AS build
WORKDIR /src
COPY . .
RUN go mod tidy && go generate ./... && CGO_ENABLED=0 go build -o /app/host ./cmd/host && CGO_ENABLED=0 go build -o /app/migrate ./cmd/migrate

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /app/host /app/host
COPY --from=build /app/migrate /app/migrate
USER 65532:65532
ENTRYPOINT ["/app/host"]
`},
		{"deploy/init-db.sql", `CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'service_contracts_app') THEN
        CREATE ROLE service_contracts_app LOGIN PASSWORD 'app_dev_password' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE NOREPLICATION;
    END IF;
END
$$;
`},
		{"docker-compose.yml", `services:
  db:
    image: postgis/postgis:17-3.5
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: notes
    volumes:
      - ./deploy/init-db.sql:/docker-entrypoint-initdb.d/init-db.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d notes"]
      interval: 2s
      timeout: 5s
      retries: 30
  migrate:
    build: .
    entrypoint: ["/app/migrate"]
    environment:
      SC_MIGRATE_DATABASE_URL: postgres://postgres:postgres@db:5432/notes?sslmode=disable
    depends_on:
      db:
        condition: service_healthy
  host:
    build: .
    environment:
      SC_DATABASE_URL: postgres://service_contracts_app:app_dev_password@db:5432/notes?sslmode=disable
      SC_HOST_NAME: notes
      SC_LISTEN_ADDR: :8080
      SC_OPS_ADDR: :9090
      SC_DRAIN_DELAY: 2s
      SC_REGION: local
      SC_ENVIRONMENT: local
      SC_JWKS_URL: ${SC_JWKS_URL:?set SC_JWKS_URL}
      SC_JWT_ISSUER: ${SC_JWT_ISSUER:?set SC_JWT_ISSUER}
      SC_JWT_AUDIENCE: ${SC_JWT_AUDIENCE:?set SC_JWT_AUDIENCE}
      SC_JOB_TIMEOUT: 30s
      SC_SHUTDOWN_TIMEOUT: 10s
    ports:
      - "8080:8080"
      - "9090:9090"
    depends_on:
      migrate:
        condition: service_completed_successfully
`},
		{".github/workflows/mtc-pr-gate.yml", `name: MTC PR Architecture Gate
on:
  pull_request:
permissions:
  contents: read
jobs:
  gate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - uses: actions/setup-go@v5
        with:
          go-version-file: go.mod
      - run: go mod download
      - run: go tool mtc -audit
      - run: go tool mtc -lint-migrations -fail-on ERROR
      - run: go tool mtc -anatomy-json > /tmp/head-anatomy.json
      - name: Compare with base
        env:
          BASE_SHA: ${{ github.event.pull_request.base.sha }}
        run: |
          git worktree add --detach /tmp/mtc-base "$BASE_SHA"
          (cd /tmp/mtc-base && go tool mtc -anatomy-json > /tmp/base-anatomy.json)
          go tool mtc -anatomy-diff -fail-on HIGH /tmp/base-anatomy.json /tmp/head-anatomy.json
`},
		{"app/doc.go", "// Package app contains generated service dependencies.\npackage app\n"},
		{"service/doc.go", "// Package service contains the generated service.\npackage service\n"},
		{"store/tables/doc.go", "// Package tables contains generated table handles.\npackage tables\n"},
		{"AGENTS.md", agentsMarkdown},
		{".mcp.json", mcpJSON},
	}
	for _, target := range targets {
		if err := root.MkdirAll(filepath.Dir(target.name), 0o750); err != nil {
			return res, fmt.Errorf("create directory for %s: %w", target.name, err)
		}
		flags := os.O_WRONLY | os.O_CREATE
		if opts.Force {
			flags |= os.O_TRUNC
		} else {
			flags |= os.O_EXCL
		}
		file, err := root.OpenFile(target.name, flags, 0o600)
		if errors.Is(err, os.ErrExist) && !opts.Force {
			res.Skipped = append(res.Skipped, target.name)
			continue
		}
		if err != nil {
			return res, fmt.Errorf("open %s: %w", target.name, err)
		}
		_, err = io.WriteString(file, target.content)
		closeErr := file.Close()
		if err != nil {
			return res, fmt.Errorf("write %s: %w", target.name, err)
		}
		if closeErr != nil {
			return res, fmt.Errorf("close %s: %w", target.name, closeErr)
		}
		res.Created = append(res.Created, target.name)
	}
	return res, nil
}

func writeInitProjectText(w io.Writer, res InitProjectResult) error {
	for _, name := range res.Created {
		if _, err := fmt.Fprintf(w, "created %s\n", name); err != nil {
			return err
		}
	}
	for _, name := range res.Skipped {
		if _, err := fmt.Fprintf(w, "skipped %s (already exists)\n", name); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "Next steps: go mod tidy && go generate ./... && go build ./...")
	return err
}
