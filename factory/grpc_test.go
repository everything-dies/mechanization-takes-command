package factory

import (
	"context"
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestMapGRPCError(test *testing.T) {
	for _, fixture := range []struct {
		code codes.Code
		want error
	}{
		{codes.OK, nil},
		{codes.AlreadyExists, platform.ErrConflict},
		{codes.Unavailable, platform.ErrUnavailable},
		{codes.ResourceExhausted, platform.ErrUnavailable},
		{codes.Aborted, platform.ErrUnavailable},
		{codes.DeadlineExceeded, platform.ErrTimeout},
		{codes.NotFound, platform.ErrNotFound},
		{codes.InvalidArgument, platform.ErrRejected},
		{codes.PermissionDenied, platform.ErrRejected},
		{codes.Canceled, platform.ErrRejected},
		{codes.Unknown, platform.ErrRejected},
		{codes.FailedPrecondition, platform.ErrRejected},
		{codes.OutOfRange, platform.ErrRejected},
		{codes.Unauthenticated, platform.ErrRejected},
		{codes.Internal, platform.ErrRejected},
		{codes.DataLoss, platform.ErrRejected},
		{codes.Unimplemented, platform.ErrRejected},
	} {
		test.Run(fixture.code.String(), func(test *testing.T) {
			if got := MapGRPCError(status.Error(fixture.code, "downstream message")); !errors.Is(got, fixture.want) {
				test.Fatalf("MapGRPCError(%s) = %v, want %v", fixture.code, got, fixture.want)
			}
		})
	}
}

func TestGRPCTraceUnaryClientInterceptor(test *testing.T) {
	ctx := platform.WithTrace(context.Background(), "parking-request-7")
	var got string
	invoke := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		values, _ := metadata.FromOutgoingContext(ctx)
		got = values.Get(platform.TraceHeader)[0]
		return nil
	}
	if err := GRPCTraceUnaryClientInterceptor(ctx, "/occupancy.v1.Occupancy/Get", nil, nil, nil, invoke); err != nil || got != "parking-request-7" {
		test.Fatalf("trace metadata=%q, error=%v", got, err)
	}
}
