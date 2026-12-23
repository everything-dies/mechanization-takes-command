package syncdrivergroups

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	driverschema "github.com/fernandocamargo/contracts-experiment/service-contracts/services/driver-schema/client"
)

type Event struct {
	Group string `json:"group"`
}

func Identify(event Event) string { return event.Group }

func Handle(ctx context.Context, env factory.Env, event Event) error {
	_, err := env.Services.DriverSchema.GetGroup(ctx, driverschema.GetGroupParams{ID: event.Group})
	return err
}

func Transient(err error) bool { return errors.Is(err, platform.ErrNotFound) }
