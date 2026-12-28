// Package checkdrivergroups reconciles local driver groups with their outside schema.
package checkdrivergroups

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	driverschema "github.com/fernandocamargo/contracts-experiment/service-contracts/services/driver-schema/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

type Item = tables.DriverGroup

type Observation struct {
	ID       string
	Revision string
	Name     string
}

func Select(factory.Tick) store.Filter[Item] { return store.Filter[Item]{} }

func Observe(ctx context.Context, services app.Services, item Item, _ factory.Tick) (Observation, error) {
	group, err := services.DriverSchema.GetGroup(ctx, driverschema.GetGroupParams{ID: item.ID})
	if err != nil {
		return Observation{}, err
	}
	value, ok := group.(*driverschema.DriverGroup)
	if !ok {
		return Observation{}, errors.New("driver schema returned no group")
	}
	if value.ID != item.ID {
		return Observation{}, errors.New("driver schema returned a different group")
	}
	return Observation{ID: value.ID, Revision: value.Revision, Name: value.Name}, nil
}

func Reconcile(ctx context.Context, env factory.Env, item Item, observation Observation, _ factory.Tick) error {
	if item.Revision == observation.Revision && item.Name == observation.Name {
		return nil
	}
	item.Revision, item.Name = observation.Revision, observation.Name
	_, err := tables.DriverGroups.Put(ctx, env.Tx, item, item.Version)
	return err
}

func Transient(err error) bool {
	return errors.Is(err, platform.ErrUnavailable) || errors.Is(err, platform.ErrTimeout)
}

// Audit identifies the change committed by this feature.
func Audit(item Item, _ Observation, _ factory.Tick) factory.Change {
	return factory.Change{Subject: "driver_groups/" + item.ID}
}
