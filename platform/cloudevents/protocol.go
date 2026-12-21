// Package cloudevents adapts CloudEvents HTTP push deliveries to platform messages.
package cloudevents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	cehttp "github.com/cloudevents/sdk-go/v2/protocol/http"
	"github.com/cloudevents/sdk-go/v2/types"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/jwtauth"
)

// Protocol decodes CloudEvents and answers HTTP Webhook Abuse Protection requests.
type Protocol struct {
	// Tokens must verify tokens for this push endpoint's audience.
	Tokens         platform.Tokens
	AllowedOrigins []string
}

// New configures a protocol with a JWT verifier for the configured issuer and audience.
func New(ctx context.Context, endpoint string, issuer string, audience string, allowedOrigins []string) (*Protocol, error) {
	tokens, err := jwtauth.New(ctx, endpoint, issuer, audience)
	if err != nil {
		return nil, err
	}
	return &Protocol{Tokens: tokens, AllowedOrigins: slices.Clone(allowedOrigins)}, nil
}

var _ platform.PushProtocol = (*Protocol)(nil)

// Decode authenticates the sender and decodes a structured or binary CloudEvent.
func (protocol *Protocol) Decode(ctx context.Context, request *http.Request) (platform.PushEnvelope, error) {
	headers := request.Header.Values("Authorization")
	if len(headers) != 1 || protocol.Tokens == nil {
		return platform.PushEnvelope{}, platform.ErrUnauthenticated
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	token = strings.TrimSpace(token)
	if !strings.EqualFold(scheme, "Bearer") || token == "" {
		return platform.PushEnvelope{}, platform.ErrUnauthenticated
	}
	if _, err := protocol.Tokens.Verify(ctx, token); err != nil {
		if errors.Is(err, platform.ErrUnavailable) || ctx.Err() != nil {
			return platform.PushEnvelope{}, platform.ErrUnavailable
		}
		return platform.PushEnvelope{}, platform.ErrUnauthenticated
	}
	event, err := cehttp.NewEventFromHTTPRequest(request)
	if err != nil || event.Validate() != nil {
		return platform.PushEnvelope{}, platform.ErrMalformedPush
	}
	extensions := event.Extensions()
	tenant, _ := extensions["tenant"].(string)
	var attempt int32
	if value, ok := extensions["attempt"]; ok {
		attempt, err = types.ToInteger(value)
		if err != nil || attempt < 0 {
			return platform.PushEnvelope{}, platform.ErrMalformedPush
		}
	}
	// Length-prefix the source before hashing so the pair is unambiguous and fits database keys.
	source := event.Source()
	deliveryID := sha256.Sum256(fmt.Appendf(nil, "%d:%s%s", len(source), source, event.ID()))
	return platform.PushEnvelope{Message: platform.Message{
		ID: hex.EncodeToString(deliveryID[:]), Tenant: tenant, Body: event.Data(), Attempt: int(attempt),
	}}, nil
}

// Confirm delegates the OPTIONS response to the SDK with the endpoint's allowed origins.
func (protocol *Protocol) Confirm(_ context.Context, request *http.Request, _ *platform.PushHandshake, response http.ResponseWriter) error {
	origin := request.Header.Get("WebHook-Request-Origin")
	// The SDK matches prefixes. Require an exact configured origin unless a wildcard was configured.
	if origin == "" || (!slices.Contains(protocol.AllowedOrigins, "*") && !slices.Contains(protocol.AllowedOrigins, origin)) {
		return platform.ErrMalformedPush
	}
	sdk := cehttp.Protocol{WebhookConfig: &cehttp.WebhookConfig{AllowedOrigins: protocol.AllowedOrigins}}
	sdk.OptionsHandler(response, request)
	return nil
}
