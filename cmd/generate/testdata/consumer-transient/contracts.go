package syncdrivergroups

import (
	"context"
	"errors"

	"example.com/checkout/app"
	driverschema "example.com/checkout/services/driver-schema/client"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type Event struct {
	Group string `json:"group"`
}

func Identify(event Event) string { return event.Group }

type Prepared struct{ ID string }

func Prepare(ctx context.Context, services app.Services, event Event) (Prepared, error) {
	result, err := services.DriverSchema.GetGroup(ctx, driverschema.GetGroupParams{ID: event.Group})
	if err != nil {
		return Prepared{}, err
	}
	group, ok := result.(*driverschema.DriverGroup)
	if !ok {
		return Prepared{}, errors.New("missing driver group")
	}
	return Prepared{ID: group.ID}, nil
}

func Handle(_ context.Context, _ factory.Env, event Event, prepared Prepared) error {
	if prepared.ID != event.Group {
		return factory.ErrMalformed
	}
	return nil
}

func Transient(err error) bool { return errors.Is(err, platform.ErrNotFound) }
