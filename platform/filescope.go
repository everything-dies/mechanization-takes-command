package platform

import "context"

type fileTenantKey struct{}

// WithFileTenant scopes tenant-owned bucket names to the current city.
func WithFileTenant(ctx context.Context, tenant string) context.Context {
	return context.WithValue(ctx, fileTenantKey{}, tenant)
}

// TenantFromContext returns the city scope used by tenant-owned buckets.
func TenantFromContext(ctx context.Context) (string, bool) {
	tenant, ok := ctx.Value(fileTenantKey{}).(string)
	return tenant, ok
}
