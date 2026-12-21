package fake

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestPartnersLookup(test *testing.T) {
	garage := platform.PartnerCredentials{
		ID: "garage", Tenant: "lisbon", Active: true,
		Secrets: []string{"11111111111111111111111111111111", "22222222222222222222222222222222"},
		Grants:  map[string][]string{"lisbon": {"write"}},
	}
	inactive := platform.PartnerCredentials{ID: "inactive", Tenant: "lisbon"}
	partners := Partners{"garage": garage, "inactive": inactive}
	for _, want := range []platform.PartnerCredentials{garage, inactive} {
		got, found, err := partners.Lookup(test.Context(), want.ID)
		if err != nil || !found || !reflect.DeepEqual(got, want) {
			test.Errorf("Lookup(%q) returned found=%v, error=%v, credentials match=%v", want.ID, found, err, reflect.DeepEqual(got, want))
		}
	}
	if _, found, err := partners.Lookup(test.Context(), "unknown"); found || err != nil {
		test.Errorf("unknown partner returned found=%v, error=%v", found, err)
	}
	ctx, cancel := context.WithCancel(test.Context())
	cancel()
	if _, found, err := partners.Lookup(ctx, garage.ID); found || !errors.Is(err, context.Canceled) {
		test.Errorf("cancelled lookup returned found=%v, error=%v", found, err)
	}
}
