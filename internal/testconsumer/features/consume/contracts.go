// Package consume supplies the consume contract for lifecycle tests.
package consume

import (
	"context"

	"github.com/everything-dies/mechanization-takes-command/factory"
)

type Event struct{}

func Identify(event Event) string {
	return ""
}

func Handle(ctx context.Context, env factory.Env, event Event) error {
	return nil
}
