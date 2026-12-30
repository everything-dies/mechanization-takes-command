package platform

import (
	"context"
	"time"
)

// AccessAuditEvent describes an authorization decision.
type AccessAuditEvent struct {
	ID                                                       string
	OccurredAt                                               time.Time
	Tenant, Actor, AgentID, OwnerID, Feature, Action, Target string
	ResourceVersion                                          int64
	Purpose, Policy, GrantRef, Decision, TraceID             string
	SafeMeta                                                 map[string]string
}

// AccessAuditor durably records authorization decisions.
type AccessAuditor interface {
	Record(context.Context, AccessAuditEvent) error
}
