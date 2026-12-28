// Package refreshdrivergroups reconciles pages of the outside driver-group schema.
package refreshdrivergroups

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	driverschema "github.com/fernandocamargo/contracts-experiment/service-contracts/services/driver-schema/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

type Observation struct {
	ID       string
	Revision string
	Name     string
}

func Fetch(ctx context.Context, services app.Services, _ factory.Tick, page factory.PageRequest) (factory.Page[Observation], error) {
	if page.Limit < 1 || page.Limit > 1000 {
		return factory.Page[Observation]{}, errors.New("invalid driver-group page limit")
	}
	result, err := services.DriverSchema.ListGroups(ctx, driverschema.ListGroupsParams{Cursor: page.Cursor, Limit: int32(page.Limit)})
	if err != nil {
		return factory.Page[Observation]{}, err
	}
	value, ok := result.(*driverschema.DriverGroupPage)
	if !ok {
		return factory.Page[Observation]{}, errors.New("driver schema returned no page")
	}
	observations := make([]Observation, 0, len(value.Items))
	for _, item := range value.Items {
		observations = append(observations, Observation{ID: item.ID, Revision: item.Revision, Name: item.Name})
	}
	return factory.Page[Observation]{Items: observations, Next: value.Next}, nil
}

func Reconcile(ctx context.Context, env factory.Env, observation Observation, _ factory.Tick) error {
	row, err := tables.DriverGroups.Get(ctx, env.Tx, observation.ID)
	if err == nil {
		if row.Revision == observation.Revision && row.Name == observation.Name {
			return nil
		}
		row.Revision, row.Name = observation.Revision, observation.Name
		_, err = tables.DriverGroups.Put(ctx, env.Tx, row, row.Version)
		return err
	}
	if !errors.Is(err, platform.ErrNotFound) {
		return err
	}
	row = tables.DriverGroup{ID: observation.ID, Revision: observation.Revision, Name: observation.Name}
	_, err = tables.DriverGroups.Put(ctx, env.Tx, row, platform.Absent)
	return err
}

// Audit identifies the change committed by this feature.
func Audit(observation Observation, _ factory.Tick) factory.Change {
	return factory.Change{Subject: "driver_groups/" + observation.ID}
}
