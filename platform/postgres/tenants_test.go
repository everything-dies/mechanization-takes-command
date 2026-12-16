package postgres_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
)

// TestTenantEnumeration proves that pages are bounded, stable and limited to enabled cities in the region.
func TestTenantEnumeration(test *testing.T) {
	pool := storetest.New(test, `INSERT INTO public.tenants (id, region, name, disabled) VALUES
		('porto', 'iberia', 'Porto', false),
		('braga', 'iberia', 'Braga', false),
		('madrid', 'iberia', 'Madrid', true),
		('lisbon', 'iberia', 'Lisbon', false),
		('lyon', 'rhone', 'Lyon', false)`)
	ctx := test.Context()
	tenants := postgres.NewTenants(pool, platform.Deployment{Region: "iberia"})
	for _, page := range []struct {
		after string
		want  []string
	}{
		{"", []string{"braga", "lisbon"}},
		{"lisbon", []string{"porto"}},
		{"porto", nil},
		{"", []string{"braga", "lisbon"}},
	} {
		got, err := tenants.List(ctx, page.after, 2)
		if err != nil || !slices.Equal(got, page.want) {
			test.Fatalf("page after %q = %v, %v, want %v", page.after, got, err, page.want)
		}
	}
	if _, err := tenants.List(ctx, "", 0); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("invalid limit returned %v", err)
	}
	_, err := pool.Exec(ctx, "UPDATE public.tenants SET disabled = true WHERE id = 'porto'")
	expectSQLState(test, err, "42501")
}
