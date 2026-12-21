package fake

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// PushProtocol accepts test bearer tokens and JSON messages.
type PushProtocol struct {
	Token string
}

// Decode checks the test token and reads the message or handshake.
func (protocol PushProtocol) Decode(_ context.Context, request *http.Request) (platform.PushEnvelope, error) {
	if protocol.Token == "" || request.Header.Get("Authorization") != "Bearer "+protocol.Token {
		return platform.PushEnvelope{}, platform.ErrUnauthenticated
	}
	if request.Header.Get("X-Push-Handshake") == "confirm" {
		return platform.PushEnvelope{Handshake: &platform.PushHandshake{}}, nil
	}
	var message platform.Message
	if err := json.NewDecoder(request.Body).Decode(&message); err != nil {
		return platform.PushEnvelope{}, platform.ErrMalformedPush
	}
	return platform.PushEnvelope{Message: message}, nil
}

// Confirm marks the handshake response with a test header.
func (PushProtocol) Confirm(_ context.Context, _ *http.Request, _ *platform.PushHandshake, response http.ResponseWriter) error {
	response.Header().Set("X-Push-Confirmed", "true")
	response.WriteHeader(http.StatusOK)
	return nil
}
