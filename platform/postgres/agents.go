package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Agents holds the live credentials registry.
type Agents struct{ pool *pgxpool.Pool }

var _ platform.Agents = (*Agents)(nil)

// NewAgents creates a registry backed by the supplied pool.
func NewAgents(pool *pgxpool.Pool) *Agents { return &Agents{pool: pool} }

// Lookup returns the current credentials for an agent.
func (agents *Agents) Lookup(ctx context.Context, id string) (platform.AgentCredentials, bool, error) {
	if agents == nil || agents.pool == nil {
		return platform.AgentCredentials{}, false, fmt.Errorf("%w: agent pool is nil", platform.ErrUnavailable)
	}
	var a platform.AgentCredentials
	err := agents.pool.QueryRow(ctx, `SELECT id, owner_id, default_tenant, roles, grants, features, active FROM public.agent_credentials WHERE id = $1`, id).Scan(&a.ID, &a.OwnerID, &a.Tenant, &a.Roles, &a.Grants, &a.Features, &a.Active)
	if errors.Is(err, pgx.ErrNoRows) {
		return platform.AgentCredentials{}, false, nil
	}
	if err != nil {
		return platform.AgentCredentials{}, false, mapError(err)
	}
	return a, true, nil
}

// Upsert saves credentials for an agent.
func (agents *Agents) Upsert(ctx context.Context, a platform.AgentCredentials) error {
	if strings.TrimSpace(a.ID) == "" || strings.TrimSpace(a.OwnerID) == "" {
		return fmt.Errorf("%w: agent ID and owner ID are required", platform.ErrRejected)
	}
	if agents == nil || agents.pool == nil {
		return fmt.Errorf("%w: agent pool is nil", platform.ErrUnavailable)
	}
	if a.Roles == nil {
		a.Roles = []string{}
	}
	if a.Features == nil {
		a.Features = []string{}
	}
	if a.Grants == nil {
		a.Grants = map[string][]string{}
	}
	_, err := agents.pool.Exec(ctx, `INSERT INTO public.agent_credentials (id, owner_id, default_tenant, roles, grants, features, active) VALUES ($1,$2,$3,$4,$5,$6,$7)
 ON CONFLICT (id) DO UPDATE SET owner_id=EXCLUDED.owner_id, default_tenant=EXCLUDED.default_tenant, roles=EXCLUDED.roles, grants=EXCLUDED.grants, features=EXCLUDED.features, active=EXCLUDED.active, updated_at=now()`, a.ID, a.OwnerID, a.Tenant, a.Roles, a.Grants, a.Features, a.Active)
	return mapError(err)
}

// Revoke disables an agent.
func (agents *Agents) Revoke(ctx context.Context, id string) error {
	return agents.setActive(ctx, id, false)
}

// Restore enables an agent.
func (agents *Agents) Restore(ctx context.Context, id string) error {
	return agents.setActive(ctx, id, true)
}
func (agents *Agents) setActive(ctx context.Context, id string, active bool) error {
	if agents == nil || agents.pool == nil {
		return fmt.Errorf("%w: agent pool is nil", platform.ErrUnavailable)
	}
	_, err := agents.pool.Exec(ctx, `UPDATE public.agent_credentials SET active=$2, updated_at=now() WHERE id=$1`, id, active)
	return mapError(err)
}
