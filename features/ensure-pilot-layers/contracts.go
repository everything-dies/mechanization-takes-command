// Package ensurepilotlayers ensures the experimentation pilot layer.
package ensurepilotlayers

import (
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	experimentation "github.com/fernandocamargo/contracts-experiment/service-contracts/services/experimentation/client"
)

func Ensure(ctx context.Context, services app.Services, _ factory.Tick) error {
	desired := experimentation.PilotLayer{ID: "pilot-layer", Revision: "pilot-v1", Name: "Pilot layer"}
	return factory.Ensure(ctx, desired,
		func(ctx context.Context, layer experimentation.PilotLayer) error {
			_, err := services.Experimentation.PutPilotLayer(ctx, &layer, experimentation.PutPilotLayerParams{ID: layer.ID})
			return err
		},
		func(ctx context.Context, wanted experimentation.PilotLayer) (experimentation.PilotLayer, error) {
			result, err := services.Experimentation.GetPilotLayer(ctx, experimentation.GetPilotLayerParams{ID: wanted.ID})
			if err != nil {
				return experimentation.PilotLayer{}, err
			}
			layer, ok := result.(*experimentation.PilotLayer)
			if !ok {
				return experimentation.PilotLayer{}, errors.New("experimentation returned no pilot layer")
			}
			return *layer, nil
		},
		func(actual, wanted experimentation.PilotLayer) bool {
			return actual.ID == wanted.ID && actual.Revision == wanted.Revision && actual.Name == wanted.Name
		})
}
