// Package ensurepilotlayers ensures the driver's pilot schema layer.
package ensurepilotlayers

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	driverschema "github.com/fernandocamargo/contracts-experiment/service-contracts/services/driver-schema/client"
)

func Ensure(ctx context.Context, services factory.Services, _ factory.Tick) error {
	desired := driverschema.DriverGroup{ID: "pilot-layer", Revision: "pilot-v1", Name: "Pilot layer"}
	return factory.Ensure(ctx, desired,
		func(ctx context.Context, group driverschema.DriverGroup) error {
			_, err := services.DriverSchema.PutGroup(ctx, &group, driverschema.PutGroupParams{ID: group.ID})
			return err
		},
		func(ctx context.Context) (driverschema.DriverGroup, error) {
			result, err := services.DriverSchema.GetGroup(ctx, driverschema.GetGroupParams{ID: desired.ID})
			if err != nil {
				return driverschema.DriverGroup{}, err
			}
			group, ok := result.(*driverschema.DriverGroup)
			if !ok {
				return driverschema.DriverGroup{}, errors.New("driver schema returned no group")
			}
			return *group, nil
		},
		func(actual, wanted driverschema.DriverGroup) bool {
			return actual.ID == wanted.ID && actual.Revision == wanted.Revision && actual.Name == wanted.Name
		})
}
