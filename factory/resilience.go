package factory

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/failsafe-go/failsafe-go/timeout"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"golang.org/x/oauth2"
)

// ErrBreakerOpen means the breaker is open, so the call fails at once.
var ErrBreakerOpen = circuitbreaker.ErrOpen

// Breaker exposes the dependency's failsafe-go circuit breaker.
type Breaker struct {
	policy circuitbreaker.CircuitBreaker[any]
}

// NewBreaker creates a service breaker shared by the handle's calls.
func NewBreaker(failures int, cooldown time.Duration) *Breaker {
	breaker := &Breaker{}
	breaker.policy = circuitbreaker.NewBuilder[any]().
		HandleIf(func(_ any, err error) bool { return DefaultTransient(err) }).
		WithFailureThreshold(uint(max(failures, 1))).WithDelay(cooldown).Build()
	return breaker
}

// Breaker returns the service-wide breaker of a dependency, made on first use.
func (runtime *Runtime) Breaker(dependency string, failures int, cooldown time.Duration) *Breaker {
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	if runtime.breakers[dependency] == nil {
		runtime.breakers[dependency] = NewBreaker(failures, cooldown)
	}
	return runtime.breakers[dependency]
}

// Open reports whether the breaker is open now.
func (breaker *Breaker) Open() bool {
	return breaker.policy.IsOpen()
}

// Transient decides which failures may be retried. The default retries ErrUnavailable and ErrTimeout only.
type Transient func(err error) bool

// DefaultTransient retries only failures that can pass.
func DefaultTransient(err error) bool {
	return errors.Is(err, platform.ErrUnavailable) || errors.Is(err, platform.ErrTimeout)
}

// Policy says how one dependency is called.
type Policy struct {
	Dependency string        // the dependency's shared breaker name
	Attempts   int           // maximum attempts for a repeatable call
	Base       time.Duration // initial retry delay
	Max        time.Duration // maximum retry delay
	Timeout    time.Duration // timeout for one call attempt
	Failures   int           // failures that open the breaker
	Cooldown   time.Duration // time before a breaker trial
}

func mergePolicy(defaultPolicy Policy, override Policy) Policy {
	if override.Attempts > 0 {
		defaultPolicy.Attempts = override.Attempts
	}
	if override.Base > 0 {
		defaultPolicy.Base = override.Base
	}
	if override.Max > 0 {
		defaultPolicy.Max = override.Max
	}
	if override.Timeout > 0 {
		defaultPolicy.Timeout = override.Timeout
	}
	if override.Failures > 0 {
		defaultPolicy.Failures = override.Failures
	}
	if override.Cooldown > 0 {
		defaultPolicy.Cooldown = override.Cooldown
	}
	return defaultPolicy
}

type serviceTransport struct{ transport http.RoundTripper }

func (transport serviceTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	if traceID := platform.TraceID(request.Context()); traceID != "" {
		request.Header.Set(platform.TraceHeader, traceID)
	}
	return transport.transport.RoundTrip(request)
}

// ServiceHTTPClient creates a transport that forwards trace ids and leaves retries to the handle.
func ServiceHTTPClient(sources ...oauth2.TokenSource) *http.Client {
	var transport http.RoundTripper = &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, DisableKeepAlives: true}
	if len(sources) != 0 && sources[0] != nil {
		transport = &oauth2.Transport{Source: sources[0], Base: transport}
	}
	return &http.Client{Transport: serviceTransport{transport: transport}}
}

type serviceAuthTransport struct {
	credentials platform.Credentials
	audience    string
	transport   http.RoundTripper
	mutex       sync.Mutex
	source      *authTokenSource
}

type repeatableCallKey struct{}

type authTokenSource struct{ source oauth2.TokenSource }

func (source *authTokenSource) Token() (*oauth2.Token, error) { return source.source.Token() }

func (transport *serviceAuthTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	original := request
	transport.mutex.Lock()
	source := transport.source
	transport.mutex.Unlock()
	call := func(source oauth2.TokenSource) (*http.Response, error) {
		attempt := original.Clone(original.Context())
		if original.Body != nil && original.GetBody != nil {
			var err error
			attempt.Body, err = original.GetBody()
			if err != nil {
				return nil, err
			}
		}
		return (&oauth2.Transport{Source: source, Base: transport.transport}).RoundTrip(attempt)
	}
	response, err := call(source)
	if err != nil || response.StatusCode != http.StatusUnauthorized || original.Context().Value(repeatableCallKey{}) != true {
		return response, err
	}
	if original.Body != nil && original.GetBody == nil {
		return response, nil
	}
	_ = response.Body.Close()
	transport.mutex.Lock()
	if transport.source == source {
		transport.source = &authTokenSource{source: transport.credentials.For(transport.audience)}
	}
	source = transport.source
	transport.mutex.Unlock()
	return call(source)
}

// ServiceHTTPClientForCredentials attaches audience credentials and retries once after a 401.
func ServiceHTTPClientForCredentials(credentials platform.Credentials, audience string) *http.Client {
	base := &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, DisableKeepAlives: true}
	transport := &serviceAuthTransport{credentials: credentials, audience: audience, transport: base, source: &authTokenSource{source: credentials.For(audience)}}
	return &http.Client{Transport: serviceTransport{transport: transport}, CheckRedirect: func(request *http.Request, via []*http.Request) error {
		if len(via) != 0 && !sameOrigin(via[0].URL, request.URL) {
			return http.ErrUseLastResponse
		}
		return nil
	}}
}

func sameOrigin(first, second *url.URL) bool {
	return strings.EqualFold(first.Scheme, second.Scheme) && strings.EqualFold(first.Host, second.Host)
}

func (runtime *Runtime) execute(ctx context.Context, policy Policy, repeatable bool, transient Transient, call func(context.Context) (any, error)) (any, error) {
	if ctx.Err() != nil {
		return nil, fmt.Errorf("%w: %w", platform.ErrTimeout, ctx.Err())
	}
	deadline, bounded := sagaDeadline(ctx)
	if transient == nil {
		transient = DefaultTransient
	}
	breakerHandle := runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown)
	breaker := breakerHandle.policy
	if breakerHandle.Open() && breaker.RemainingDelay() > 0 {
		return nil, ErrBreakerOpen
	}
	sagaCall := StepKey(ctx) != ""
	executionContext := ctx
	if sagaCall {
		executionContext = context.WithoutCancel(ctx)
	}
	var timerDeadline time.Time
	if bounded {
		timerDeadline = time.Now().Add(deadline.Sub(runtime.Deps.Clock.Now()))
	}
	remaining := func() time.Duration {
		return min(time.Until(timerDeadline), deadline.Sub(runtime.Deps.Clock.Now()))
	}
	var policies []failsafe.Policy[any]
	if repeatable && policy.Attempts > 1 {
		maximum := min(policy.Max, math.MaxInt64/2)
		if maximum <= 0 {
			maximum = math.MaxInt64 / 2
		}
		// Center the library's ±20% jitter above Base and leave room below Max.
		maximum -= (maximum-1)/6 + 1
		base := min(policy.Base, maximum)
		base += min(base/4, maximum-base)
		retry := retrypolicy.NewBuilder[any]().
			HandleIf(func(_ any, err error) bool { return !errors.Is(err, errDeadline) && transient(err) }).
			WithMaxRetries(policy.Attempts-1).
			WithBackoff(base, maximum).
			WithJitterFactor(.2)
		if bounded {
			retryContext, cancel := context.WithCancelCause(executionContext)
			defer cancel(nil)
			executionContext = retryContext
			retry.OnRetryScheduled(func(event failsafe.ExecutionScheduledEvent[any]) {
				if event.Delay >= remaining() {
					cancel(errDeadline)
				}
			})
		}
		policies = append(policies, retry.Build())
	}
	if policy.Timeout > 0 {
		policies = append(policies, timeout.New[any](policy.Timeout))
	}
	policies = append(policies, breaker)
	result, err := failsafe.With(policies...).WithContext(executionContext).GetWithExecution(func(execution failsafe.Execution[any]) (any, error) {
		attemptContext := execution.Context()
		if sagaCall {
			attemptContext = ctx
		}
		limit := policy.Timeout
		if bounded {
			left := remaining()
			if left <= 0 {
				return nil, errDeadline
			}
			if limit <= 0 || left < limit {
				limit = left
			}
		}
		if limit > 0 && sagaCall {
			var cancel context.CancelFunc
			attemptContext, cancel = context.WithTimeout(attemptContext, limit)
			defer cancel()
		}
		result, callError := call(attemptContext)
		return result, MapServiceError(callError)
	})
	if errors.Is(context.Cause(executionContext), errDeadline) {
		return nil, errDeadline
	}
	if errors.Is(err, circuitbreaker.ErrOpen) {
		return nil, ErrBreakerOpen
	}
	return result, err
}

// Call runs a repeatable service call with timeout, retries and the service breaker.
func Call[T any](ctx context.Context, runtime *Runtime, policy Policy, transient Transient, call func(context.Context) (T, error)) (T, error) {
	var zero T
	result, err := runtime.execute(ctx, policy, true, transient, func(ctx context.Context) (any, error) { return call(ctx) })
	if err != nil {
		return zero, err
	}
	return result.(T), nil
}

// RunService applies a typed handle's timeout, retry and breaker policies.
func RunService[T any](ctx context.Context, policy Policy, breaker *Breaker, repeatable bool, call func(context.Context) (T, error)) (T, error) {
	var zero T
	var policies []failsafe.Policy[T]
	if repeatable && policy.Attempts > 1 {
		policies = append(policies, retrypolicy.NewBuilder[T]().
			HandleIf(func(_ T, err error) bool { return DefaultTransient(err) }).
			WithMaxRetries(policy.Attempts-1).WithBackoff(policy.Base, policy.Max).WithJitterFactor(.5).Build())
	}
	if policy.Timeout > 0 {
		policies = append(policies, timeout.New[T](policy.Timeout))
	}
	result, err := failsafe.With(policies...).ComposeAny(breaker.policy).WithContext(ctx).GetWithExecution(func(execution failsafe.Execution[T]) (T, error) {
		callContext := context.WithValue(execution.Context(), repeatableCallKey{}, repeatable)
		result, callError := call(callContext)
		return result, MapServiceError(callError)
	})
	if errors.Is(err, circuitbreaker.ErrOpen) {
		return zero, ErrBreakerOpen
	}
	return result, MapServiceError(err)
}

// Ensure accepts an existing outside definition only when it matches the requested value.
func Ensure[T any](ctx context.Context, desired T, create func(context.Context, T) error, read func(context.Context) (T, error), same func(T, T) bool) error {
	if err := create(ctx, desired); !errors.Is(err, platform.ErrConflict) {
		return err
	}
	actual, err := read(ctx)
	if err != nil {
		return err
	}
	if !same(actual, desired) {
		return fmt.Errorf("%w: outside definition differs", platform.ErrConflict)
	}
	return nil
}

// MapServiceError maps transport failures to platform errors.
func MapServiceError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, timeout.ErrExceeded) {
		return fmt.Errorf("%w: %w", platform.ErrTimeout, err)
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return fmt.Errorf("%w: %w", platform.ErrTimeout, err)
	}
	if errors.As(err, &networkError) {
		return fmt.Errorf("%w: %w", platform.ErrUnavailable, err)
	}
	return err
}

// MapServiceStatus maps an OpenAPI response status to its platform error.
func MapServiceStatus(status int) error {
	switch {
	case status == http.StatusConflict:
		return platform.ErrConflict
	case status == http.StatusNotFound:
		return platform.ErrNotFound
	case status == http.StatusRequestTimeout || status == http.StatusGatewayTimeout:
		return platform.ErrTimeout
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
		return platform.ErrUnavailable
	case status >= http.StatusBadRequest:
		return platform.ErrRejected
	default:
		return nil
	}
}

// Degrade runs an optional call: when it fails, the feature goes on without it.
func Degrade[T any](ctx context.Context, runtime *Runtime, policy Policy, call func(context.Context) (T, error)) (T, bool) {
	result, err := Call(ctx, runtime, policy, nil, call)
	return result, err == nil
}
