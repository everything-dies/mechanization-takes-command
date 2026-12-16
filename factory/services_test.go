package factory

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestContractTransactionsExposeOnlyDocumentMethods(test *testing.T) {
	field, _ := reflect.TypeFor[Env]().FieldByName("Tx")
	if _, exists := field.Type.MethodByName("Rows"); exists {
		test.Error("Env.Tx exposes raw SQL")
	}
	field, _ = reflect.TypeFor[ReadEnv]().FieldByName("Tx")
	if field.Type.NumMethod() != 2 || field.Type.Method(0).Name != "Get" || field.Type.Method(1).Name != "Scan" {
		test.Errorf("ReadEnv.Tx should expose Get and Scan, got %v", field.Type)
	}
}

func TestGeneratedTableUsesTheContractTransaction(test *testing.T) {
	database := newPostgresStore(test)
	runtime := New(platform.Dependencies{Store: database})
	ctx := test.Context()
	tariffs := tables.Tariffs
	rollback := errors.New("cancel tariff change")
	err := runtime.transaction(ctx, "east", func(transaction platform.Tx) error {
		_, err := tariffs.Put(ctx, transaction, tables.Tariff{
			ID: "one", Name: "Morning", Status: "active",
			UpdatedAt: pgtype.Timestamptz{Time: time.Unix(1, 0), Valid: true},
		}, platform.Absent)
		if err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		test.Fatalf("contract transaction = %v", err)
	}
	err = runtime.transaction(ctx, "east", func(transaction platform.Tx) error {
		_, readError := tariffs.Get(ctx, transaction, "one")
		return readError
	})
	if !errors.Is(err, platform.ErrNotFound) {
		test.Fatalf("tariff after rollback = %v", err)
	}
}
