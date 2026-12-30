package fake

import (
	"context"
	"maps"
	"sync"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// AccessAuditor records independent copies of access decisions.
type AccessAuditor struct {
	mutex    sync.Mutex
	Events   []platform.AccessAuditEvent
	FailNext error
}

// Record stores a decision or consumes the injected failure.
func (auditor *AccessAuditor) Record(ctx context.Context, event platform.AccessAuditEvent) error {
	auditor.mutex.Lock()
	defer auditor.mutex.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if auditor.FailNext != nil {
		err := auditor.FailNext
		auditor.FailNext = nil
		return err
	}
	event.SafeMeta = maps.Clone(event.SafeMeta)
	auditor.Events = append(auditor.Events, event)
	return nil
}

// Recorded returns a snapshot of recorded decisions.
func (auditor *AccessAuditor) Recorded() []platform.AccessAuditEvent {
	auditor.mutex.Lock()
	defer auditor.mutex.Unlock()
	events := append([]platform.AccessAuditEvent(nil), auditor.Events...)
	for i := range events {
		events[i].SafeMeta = maps.Clone(events[i].SafeMeta)
	}
	return events
}
