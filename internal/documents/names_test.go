package documents

import "testing"

func TestRuntimeDocumentNamesUseReservedPrefix(test *testing.T) {
	if len(Schedule) < len(Prefix) || Schedule[:len(Prefix)] != Prefix {
		test.Errorf("schedule document name %q lacks prefix %q", Schedule, Prefix)
	}
	for _, name := range []string{Idempotency, Handled, Sagas, Schedule} {
		if !Reserved(name) {
			test.Errorf("runtime document name %q is not reserved", name)
		}
	}
	if !Reserved(Prefix + "future-kind") {
		test.Error("the runtime prefix does not reserve a future document name")
	}
}
