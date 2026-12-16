package factory

import (
	"context"
	"errors"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
)

func serializationFailure(err error) bool {
	var state interface{ SQLState() string }
	return errors.As(err, &state) && state.SQLState() == "40001"
}

func (runtime *Runtime) retrySerializable(ctx context.Context, retries int, attempt func() error) error {
	delays := DefaultPolicy("store")
	policy := retrypolicy.NewBuilder[any]().
		HandleIf(func(_ any, err error) bool { return serializationFailure(err) }).
		WithMaxRetries(retries).
		WithBackoff(delays.Base, delays.Max).
		ReturnLastFailure().
		OnRetry(func(failsafe.ExecutionEvent[any]) {
			if runtime.storeRetryMetric != nil {
				runtime.storeRetryMetric.Add(ctx, 1)
			}
		}).
		Build()
	err := failsafe.With(policy).WithContext(ctx).Run(attempt)
	if serializationFailure(err) {
		return Conflict("the resource changed; read it again")
	}
	return err
}
