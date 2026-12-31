package postgres

import (
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func TestIsSafeInlineTenant(t *testing.T) {
	for _, safe := range []string{"lisbon", "tenant-123", "org_42.eu:prod", platform.EveryTenant, "a/b@c"} {
		if !isSafeInlineTenant(safe) {
			t.Errorf("expected %q to be safe for fused begin", safe)
		}
	}
	for _, unsafe := range []string{"", "tenant'quote", "a; DROP TABLE x", "line\nbreak", "has space", "back\\slash", "nul\x00byte"} {
		if isSafeInlineTenant(unsafe) {
			t.Errorf("expected %q to fall back to parameterized set_config", unsafe)
		}
	}
}
