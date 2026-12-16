package factory

import (
	"reflect"
	"testing"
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
