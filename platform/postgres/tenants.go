package postgres

import (
	"context"
	"fmt"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Tenants enumerates enabled cities in one deployment region.
type Tenants struct {
	pool   *pgxpool.Pool
	region string
}

var _ platform.Tenants = (*Tenants)(nil)

// NewTenants binds city enumeration to the deployment region.
func NewTenants(pool *pgxpool.Pool, deployment platform.Deployment) *Tenants {
	return &Tenants{pool: pool, region: deployment.Region}
}

// List returns at most limit enabled city identifiers strictly after the cursor.
func (tenants *Tenants) List(ctx context.Context, after string, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("%w: tenant page size must be positive", platform.ErrRejected)
	}
	rows, err := tenants.pool.Query(ctx, `
		SELECT id FROM public.tenants
		WHERE region = $1 AND NOT disabled AND id COLLATE "C" > $2
		ORDER BY id COLLATE "C" LIMIT $3`, tenants.region, after, limit)
	if err != nil {
		return nil, mapError(err)
	}
	identifiers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return identifiers, mapError(err)
}
