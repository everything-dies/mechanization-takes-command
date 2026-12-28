// Package ensure supplies the ensure contract for lifecycle tests.
package ensure

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/internal/testconsumer/app"
)

func Ensure(ctx context.Context, services app.Services, tick factory.Tick) error {
	return nil
}
