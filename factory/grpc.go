package factory

import (
	"context"
	"errors"
	"sync"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type grpcTokenSource struct{ source oauth2.TokenSource }

func (source grpcTokenSource) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if source.source == nil {
		return nil, errors.New("gRPC credentials are missing")
	}
	token, err := source.source.Token()
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": "Bearer " + token.AccessToken}, nil
}

func (grpcTokenSource) RequireTransportSecurity() bool { return true }

// GRPCServiceCredentials shares refreshed credentials across handle copies.
type GRPCServiceCredentials struct {
	credentials platform.Credentials
	audience    string
	mutex       sync.Mutex
	source      *grpcTokenSource
}

// NewGRPCServiceCredentials binds one audience to its token source.
func NewGRPCServiceCredentials(credentials platform.Credentials, audience string) *GRPCServiceCredentials {
	return &GRPCServiceCredentials{
		credentials: credentials,
		audience:    audience,
		source:      &grpcTokenSource{source: credentials.For(audience)},
	}
}

func (credentials *GRPCServiceCredentials) tokenSource(rejected *grpcTokenSource) *grpcTokenSource {
	credentials.mutex.Lock()
	defer credentials.mutex.Unlock()
	// A late rejection must not replace the source another call already refreshed.
	if rejected == credentials.source {
		credentials.source = &grpcTokenSource{source: credentials.credentials.For(credentials.audience)}
	}
	return credentials.source
}

// RunGRPCService applies the handle policy, refreshes credentials once after authentication failure, and maps gRPC errors.
func RunGRPCService[T any](ctx context.Context, handle ServiceHandle, repeatable bool, credentials *GRPCServiceCredentials, call func(context.Context, credentials.PerRPCCredentials) (T, error)) (T, error) {
	refreshed := false
	return CallService(ctx, handle, repeatable, func(callContext context.Context) (T, error) {
		if credentials == nil {
			var zero T
			return zero, platform.ErrRejected
		}
		source := credentials.tokenSource(nil)
		result, err := call(callContext, source)
		if status.Code(err) == codes.Unauthenticated {
			refreshedSource := credentials.tokenSource(source)
			if repeatable && !refreshed {
				refreshed = true
				result, err = call(callContext, refreshedSource)
			}
		}
		return result, MapGRPCError(err)
	})
}

// MapGRPCError maps a gRPC status to the shared platform error vocabulary.
func MapGRPCError(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.AlreadyExists:
		return platform.ErrConflict
	case codes.Unavailable, codes.ResourceExhausted, codes.Aborted:
		return platform.ErrUnavailable
	case codes.DeadlineExceeded:
		return platform.ErrTimeout
	case codes.NotFound:
		return platform.ErrNotFound
	case codes.OK:
		return nil
	default:
		return platform.ErrRejected
	}
}

// GRPCTraceUnaryClientInterceptor forwards the request trace id as gRPC metadata.
func GRPCTraceUnaryClientInterceptor(ctx context.Context, method string, request any, reply any, connection *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
	traceID := platform.TraceID(ctx)
	if traceID != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, platform.TraceHeader, traceID)
	}
	return invoke(ctx, method, request, reply, connection, options...)
}
