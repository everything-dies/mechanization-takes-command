package postgres

import (
	"errors"
	"testing"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func TestAccessAuditValidation(t *testing.T) {
	auditor := NewAccessAuditor(nil)
	event := platform.AccessAuditEvent{Actor: "alice", Feature: "clinical", Action: "read", Decision: "allow"}
	if err := auditor.Record(t.Context(), platform.AccessAuditEvent{}); !errors.Is(err, platform.ErrRejected) {
		t.Fatalf("invalid event: %v", err)
	}
	if err := auditor.Record(t.Context(), event); !errors.Is(err, platform.ErrUnavailable) {
		t.Fatalf("missing pool: %v", err)
	}
}
