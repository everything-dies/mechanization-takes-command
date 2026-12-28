package factory

import (
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/ogen-go/ogen/validate"
)

// OutboxHTTPError maps unexpected status codes to delivery failures.
func OutboxHTTPError(err error) error {
	var response *validate.UnexpectedStatusCodeError
	if errors.As(err, &response) {
		if failure := MapServiceStatus(response.StatusCode); DefaultTransient(failure) {
			return failure
		}
		return platform.ErrRejected
	}
	return err
}
