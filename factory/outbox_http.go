package factory

import (
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/ogen-go/ogen/validate"
)

func outboxHTTPError(err error) error {
	var response *validate.UnexpectedStatusCodeError
	if errors.As(err, &response) {
		if failure := MapServiceStatus(response.StatusCode); DefaultTransient(failure) {
			return failure
		}
		return platform.ErrRejected
	}
	return err
}
