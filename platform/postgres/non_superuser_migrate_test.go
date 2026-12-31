package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform/postgres"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestMigrateAsNonSuperuserCreatorRole verifies that a managed PostgreSQL 17
// non-superuser owner role (such as Neon, RDS, or Cloud SQL where CREATEROLE
// grants ADMIN with SET FALSE on created roles) completes postgres.Migrate
// without manual pre-bootstrap GRANTs.
func TestMigrateAsNonSuperuserCreatorRole(test *testing.T) {
	ctx := test.Context()
	pool := storetest.New(test)
	admin := storetest.Admin(test, pool)

	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		test.Fatalf("generate suffix: %v", err)
	}
	suffix := hex.EncodeToString(raw[:])
	roleName := "mtc_ns_owner_" + suffix
	dbName := "mtc_ns_db_" + suffix
	password := "ns_pass_" + suffix
	roleIdent := pgx.Identifier{roleName}.Sanitize()
	dbIdent := pgx.Identifier{dbName}.Sanitize()

	if _, err := admin.Exec(ctx, "CREATE ROLE "+roleIdent+" LOGIN PASSWORD '"+password+"' NOSUPERUSER CREATEROLE NOBYPASSRLS"); err != nil {
		test.Fatalf("create non-superuser role: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+dbIdent+" OWNER "+roleIdent); err != nil {
		test.Fatalf("create database: %v", err)
	}
	test.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "DROP DATABASE IF EXISTS "+dbIdent+" WITH (FORCE)")
		_, _ = admin.Exec(cleanCtx, "DROP ROLE IF EXISTS "+roleIdent)
	})

	// Simulate PostgreSQL 16/17 post-CREATE ROLE ownership on managed providers
	// (createrole_self_grant = ''): ADMIN without SET permission.
	if _, err := admin.Exec(ctx, "GRANT service_contracts_owner TO "+roleIdent+" WITH ADMIN OPTION, SET FALSE"); err != nil {
		test.Fatalf("grant admin without set: %v", err)
	}

	var hasSetBefore bool
	if err := admin.QueryRow(ctx, "SELECT pg_has_role($1, 'service_contracts_owner', 'SET')", roleName).Scan(&hasSetBefore); err != nil {
		test.Fatalf("check initial SET role membership: %v", err)
	}
	if hasSetBefore {
		test.Fatalf("expected %s not to have SET on service_contracts_owner before migration", roleName)
	}

	// Pre-install postgis as superuser (managed hosts like Neon expose postgis
	// as a trusted extension to their non-superuser owner role).
	targetAdminCfg := admin.Config().Copy()
	targetAdminCfg.ConnConfig.Database = dbName
	targetAdmin, err := pgxpool.NewWithConfig(ctx, targetAdminCfg)
	if err != nil {
		test.Fatalf("open target admin pool: %v", err)
	}
	if _, extErr := targetAdmin.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public"); extErr != nil {
		targetAdmin.Close()
		test.Fatalf("install postgis: %v", extErr)
	}
	targetAdmin.Close()

	nonSuperCfg := admin.Config().Copy()
	nonSuperCfg.ConnConfig.Database = dbName
	nonSuperCfg.ConnConfig.User = roleName
	nonSuperCfg.ConnConfig.Password = password
	nonSuperPool, err := pgxpool.NewWithConfig(ctx, nonSuperCfg)
	if err != nil {
		test.Fatalf("open non-superuser pool: %v", err)
	}
	defer nonSuperPool.Close()

	if migErr := postgres.Migrate(ctx, nonSuperPool, nil); migErr != nil {
		test.Fatalf("Migrate as non-superuser CREATEROLE failed: %v", migErr)
	}

	var hasSetAfter bool
	if scanErr := admin.QueryRow(ctx, "SELECT pg_has_role($1, 'service_contracts_owner', 'SET')", roleName).Scan(&hasSetAfter); scanErr != nil {
		test.Fatalf("check post-migration SET role membership: %v", scanErr)
	}
	if !hasSetAfter {
		test.Fatalf("expected %s to gain SET on service_contracts_owner during migration", roleName)
	}
}
