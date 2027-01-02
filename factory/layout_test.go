package factory

import (
	"testing"
	"unsafe"
)

func TestHotPathStructPacking(t *testing.T) {
	// Ensure boolean flags remain packed in trailing words instead of introducing
	// avoidable 7-byte interior alignment holes on 64-bit architectures.
	if got := unsafe.Sizeof(featureScope{}); got > 80 {
		t.Fatalf("featureScope size regressed to %d bytes (want <= 80)", got)
	}
	if got := unsafe.Sizeof(featureMount{}); got > 80 {
		t.Fatalf("featureMount size regressed to %d bytes (want <= 80)", got)
	}
}
