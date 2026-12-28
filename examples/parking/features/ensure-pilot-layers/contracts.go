// Package ensurepilotlayers ensures the experimentation pilot layer.
package ensurepilotlayers

import (
	"context"
	"errors"

	"example.com/parking/app"
	experimentation "example.com/parking/services/experimentation/client"
	"github.com/everything-dies/mechanization-takes-command/factory"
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
