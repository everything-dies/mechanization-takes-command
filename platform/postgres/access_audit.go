package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AccessAuditor records access decisions outside business transactions.
type AccessAuditor struct{ pool *pgxpool.Pool }

// NewAccessAuditor creates a pool-backed auditor.
func NewAccessAuditor(pool *pgxpool.Pool) *AccessAuditor { return &AccessAuditor{pool: pool} }

// Record inserts a decision using a pool connection.
func (auditor *AccessAuditor) Record(ctx context.Context, event platform.AccessAuditEvent) error {
	if strings.TrimSpace(event.Actor) == "" || strings.TrimSpace(event.Feature) == "" || strings.TrimSpace(event.Action) == "" || (event.Decision != "allow" && event.Decision != "deny") {
		return fmt.Errorf("%w: invalid access audit event", platform.ErrRejected)
	}
	if auditor == nil || auditor.pool == nil {
		return platform.ErrUnavailable
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now()
	}
	if event.SafeMeta == nil {
		event.SafeMeta = map[string]string{}
	}
	_, err := auditor.pool.Exec(ctx, `INSERT INTO public.access_audit (id, occurred_at, scope_tenant, actor, agent_id, owner_id, feature, action, target, resource_version, purpose, policy, grant_ref, decision, trace_id, safe_meta) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`, event.ID, event.OccurredAt, event.Tenant, event.Actor, event.AgentID, event.OwnerID, event.Feature, event.Action, event.Target, event.ResourceVersion, event.Purpose, event.Policy, event.GrantRef, event.Decision, event.TraceID, event.SafeMeta)
	return mapError(err)
}
