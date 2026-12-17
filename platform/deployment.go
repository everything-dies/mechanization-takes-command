package platform

import (
	"context"
	"time"
)

// Clock supplies the current time and cancellable waits.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, duration time.Duration) error
}

// Deployment holds the region, environment and schedules of one service instance.
type Deployment struct {
	Region      string
	Environment Environment
	Cron        map[string]string
	Intervals   map[string]time.Duration
	Services    map[string]string
}

// Environment identifies the deployment environment. The empty value defaults to EnvProd.
type Environment string

const (
	// EnvLocal is the developer environment.
	EnvLocal Environment = "local"
	// EnvTest is the test environment.
	EnvTest Environment = "test"
	// EnvStaging is the staging environment.
	EnvStaging Environment = "staging"
	// EnvProd is the production environment.
	EnvProd Environment = "prod"
)

// RegionConfig provides the feature switches for the deployment.
type RegionConfig interface {
	FeatureEnabled(feature string) bool
}

// Tenants lists enabled cities in the deployment region after the supplied cursor.
type Tenants interface {
	// List returns at most limit identifiers in key order. The limit must be positive.
	List(ctx context.Context, after string, limit int) ([]string, error)
}
