package factory_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/app"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	occupancy "github.com/fernandocamargo/contracts-experiment/service-contracts/services/occupancy/client"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type occupancyRPCServer struct {
	occupancy.UnimplementedOccupancyServer
	code          atomic.Uint32
	calls         atomic.Int32
	authRequired  atomic.Bool
	acceptedToken atomic.Value
	metadata      chan metadata.MD
}

func (server *occupancyRPCServer) GetOccupancy(ctx context.Context, _ *occupancy.GetOccupancyRequest) (*occupancy.GetOccupancyResponse, error) {
	server.calls.Add(1)
	values, _ := metadata.FromIncomingContext(ctx)
	server.metadata <- values
	if server.authRequired.Load() && values.Get("authorization")[0] != server.acceptedToken.Load().(string) {
		return nil, status.Error(codes.Unauthenticated, "token rejected")
	}
	if code := codes.Code(server.code.Load()); code != codes.OK {
		return nil, status.Error(code, "downstream response")
	}
	return &occupancy.GetOccupancyResponse{OccupiedSpaces: 7, Capacity: 20}, nil
}

func startOccupancyRPC(test *testing.T, server *occupancyRPCServer, credentialSource platform.Credentials) *app.Occupancy {
	test.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		test.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		test.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	if err != nil {
		test.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(certificateDER)
	if err != nil {
		test.Fatal(err)
	}
	certificate := tls.Certificate{Certificate: [][]byte{certificateDER}, PrivateKey: privateKey, Leaf: parsed}
	trust := x509.NewCertPool()
	trust.AddCert(parsed)
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})))
	occupancy.RegisterOccupancyServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	test.Cleanup(func() { grpcServer.Stop(); _ = listener.Close() })
	tlsConfig := &tls.Config{RootCAs: trust, ServerName: "localhost", MinVersion: tls.VersionTLS12}
	handle, err := app.NewOccupancy("passthrough:///occupancy-test", credentialSource, tlsConfig, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}))
	if err != nil {
		test.Fatal(err)
	}
	test.Cleanup(func() { _ = handle.Close() })
	return handle
}

func TestOccupancySendsCredentialsTraceAndMapsGRPCCodes(test *testing.T) {
	server := &occupancyRPCServer{metadata: make(chan metadata.MD, 20)}
	handle := startOccupancyRPC(test, server, platform.FixedCredentials(&oauth2.Token{AccessToken: "secret-parking-token"}))
	ctx := platform.WithTrace(context.Background(), "parking-request-7")
	result, err := handle.GetOccupancy(ctx, &occupancy.GetOccupancyRequest{FacilityId: "central"})
	if err != nil || result.GetOccupiedSpaces() != 7 {
		test.Fatalf("occupancy=%v, error=%v", result, err)
	}
	values := <-server.metadata
	if values.Get("authorization")[0] != "Bearer secret-parking-token" || values.Get(platform.TraceHeader)[0] != "parking-request-7" {
		test.Fatalf("request metadata=%v", values)
	}
	for _, fixture := range []struct {
		code codes.Code
		want error
	}{
		{codes.AlreadyExists, platform.ErrConflict},
		{codes.Unavailable, platform.ErrUnavailable},
		{codes.ResourceExhausted, platform.ErrUnavailable},
		{codes.Aborted, platform.ErrUnavailable},
		{codes.DeadlineExceeded, platform.ErrTimeout},
		{codes.NotFound, platform.ErrNotFound},
		{codes.InvalidArgument, platform.ErrRejected},
		{codes.PermissionDenied, platform.ErrRejected},
		{codes.Internal, platform.ErrRejected},
	} {
		test.Run(fixture.code.String(), func(test *testing.T) {
			server.code.Store(uint32(fixture.code))
			service := handle.WithOccupancyPolicy(factory.Policy{Attempts: 1})
			_, err := service.GetOccupancy(ctx, &occupancy.GetOccupancyRequest{FacilityId: "central"})
			<-server.metadata
			if !errors.Is(err, fixture.want) {
				test.Fatalf("gRPC %s mapped to %v, want %v", fixture.code, err, fixture.want)
			}
		})
	}
}

func TestOccupancySharesAudienceTokenAndRefreshesAfterUnauthenticated(test *testing.T) {
	const callCount = 100
	var tokenRequests atomic.Int32
	tokenEndpoint := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if audience := request.FormValue("audience"); audience != "parking-occupancy" {
			test.Errorf("token request audience = %q, want parking-occupancy", audience)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(writer, `{"access_token":"occupancy-token-%d","token_type":"Bearer","expires_in":3600}`, tokenRequests.Add(1))
	}))
	defer tokenEndpoint.Close()

	server := &occupancyRPCServer{metadata: make(chan metadata.MD, callCount+3)}
	handle := startOccupancyRPC(test, server, platform.ClientCredentials{
		Context: test.Context(), TokenURL: tokenEndpoint.URL, ClientID: "occupancy-client", ClientSecret: "test-secret",
	})
	policy := factory.Policy{Attempts: 1, Timeout: 10 * time.Second}
	first := handle.WithOccupancyPolicy(policy)
	second := handle.WithOccupancyPolicy(policy)
	call := func(service *app.Occupancy) {
		result, err := service.GetOccupancy(test.Context(), &occupancy.GetOccupancyRequest{FacilityId: "central"})
		if err != nil || result.GetOccupiedSpaces() != 7 {
			test.Errorf("GetOccupancy result = %v, error = %v", result, err)
		}
	}

	start := make(chan struct{})
	var calls sync.WaitGroup
	for index := range callCount {
		calls.Go(func() {
			<-start
			if index%2 == 0 {
				call(first)
			} else {
				call(second)
			}
		})
	}
	close(start)
	calls.Wait()
	if got := tokenRequests.Load(); got != 1 {
		test.Fatalf("token requests after %d concurrent calls = %d, want 1", callCount, got)
	}

	server.acceptedToken.Store("Bearer occupancy-token-2")
	server.authRequired.Store(true)
	call(first)
	if got := server.calls.Load(); got != callCount+2 {
		test.Fatalf("RPCs after refreshing = %d, want %d", got, callCount+2)
	}
	call(second)
	if got := tokenRequests.Load(); got != 2 {
		test.Fatalf("token requests after refreshing and reusing the token = %d, want 2", got)
	}
}

func TestGRPCServiceDropsTokenAfterSingleAttemptUnauthenticated(test *testing.T) {
	tokens := &rotatingCredentials{}
	serviceCredentials := factory.NewGRPCServiceCredentials(tokens, "audience")
	policy := factory.Policy{Attempts: 1, Failures: 3, Cooldown: time.Second}
	calls := 0
	call := func() (string, error) {
		return factory.RunGRPCService(context.Background(), factory.NewServiceHandle(policy), false, serviceCredentials, func(_ context.Context, source credentials.PerRPCCredentials) (string, error) {
			calls++
			headers, err := source.GetRequestMetadata(test.Context())
			if err != nil {
				return "", err
			}
			if calls == 1 {
				return "", status.Error(codes.Unauthenticated, "token rejected")
			}
			if headers["authorization"] != "Bearer credential-2" {
				return "", errors.New("second call did not use the refreshed token")
			}
			return "ok", nil
		})
	}
	if _, err := call(); !errors.Is(err, platform.ErrRejected) || calls != 1 {
		test.Fatalf("single attempt error=%v, calls=%d", err, calls)
	}
	if result, err := call(); err != nil || result != "ok" || calls != 2 || tokens.requests.Load() != 2 {
		test.Fatalf("second result=%q, calls=%d, credential sources=%d, error=%v", result, calls, tokens.requests.Load(), err)
	}
}

type grpcTestTokenSource func() (*oauth2.Token, error)

func (source grpcTestTokenSource) Token() (*oauth2.Token, error) { return source() }

type rotatingGRPCCredentials struct{ requests atomic.Int32 }

func (credentials *rotatingGRPCCredentials) For(string) oauth2.TokenSource {
	sequence := credentials.requests.Add(1)
	return grpcTestTokenSource(func() (*oauth2.Token, error) {
		return &oauth2.Token{AccessToken: fmt.Sprintf("occupancy-token-%d", sequence)}, nil
	})
}

type failingGRPCCredentials struct{}

func (failingGRPCCredentials) For(string) oauth2.TokenSource {
	return grpcTestTokenSource(func() (*oauth2.Token, error) { return nil, errors.New("token provider failed") })
}

func TestOccupancyRefreshesCredentialsOnceAndLogsNoToken(test *testing.T) {
	server := &occupancyRPCServer{metadata: make(chan metadata.MD, 4)}
	credentialsSource := &rotatingGRPCCredentials{}
	handle := startOccupancyRPC(test, server, credentialsSource)
	server.authRequired.Store(true)
	server.acceptedToken.Store("Bearer occupancy-token-2")
	ctx := platform.WithTrace(context.Background(), "parking-request-8")
	if _, err := handle.GetOccupancy(ctx, &occupancy.GetOccupancyRequest{FacilityId: "central"}); err != nil {
		test.Fatal(err)
	}
	first, second := <-server.metadata, <-server.metadata
	if first.Get("authorization")[0] != "Bearer occupancy-token-1" || second.Get("authorization")[0] != "Bearer occupancy-token-2" || credentialsSource.requests.Load() != 2 || server.calls.Load() != 2 {
		test.Fatalf("metadata=[%v %v], credentials=%d calls=%d", first, second, credentialsSource.requests.Load(), server.calls.Load())
	}

	logger := &fake.Logger{}
	failedServer := &occupancyRPCServer{metadata: make(chan metadata.MD, 1)}
	failedHandle := startOccupancyRPC(test, failedServer, failingGRPCCredentials{})
	_, callError := failedHandle.GetOccupancy(ctx, &occupancy.GetOccupancyRequest{FacilityId: "central"})
	if callError == nil {
		test.Fatal("expected the token request to fail")
	}
	logger.Log(ctx, "occupancy.call", map[string]any{"outcome": "success"})
	logger.Log(ctx, "occupancy.credentials.failed", map[string]any{"error": callError.Error()})
	for _, line := range logger.Lines {
		if strings.Contains(fmt.Sprint(line), "occupancy-token-") || strings.Contains(fmt.Sprint(line), "secret-parking-token") {
			test.Fatalf("token text reached log line: %+v", line)
		}
	}
}
