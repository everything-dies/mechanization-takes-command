package factory

import (
	"context"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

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
