package factory

import (
	"bytes"
	"context"
	"encoding/json"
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

// ServiceHandle holds the call policy and shared breakers of a typed client.
type ServiceHandle struct {
	policy    Policy
	breakers  *breakerSet
	breaker   *Breaker
	transient Transient
}

// NewServiceHandle creates the root handle for one configured dependency.
func NewServiceHandle(policy Policy) ServiceHandle {
	return ServiceHandle{policy: policy, breakers: newBreakerSet()}.WithPolicy(Policy{})
}

// Policy returns the effective policy without exposing mutable breaker state.
func (handle ServiceHandle) Policy() Policy { return handle.policy }

// WithPolicy preserves the dependency and shares breakers for matching settings.
func (handle ServiceHandle) WithPolicy(override Policy) ServiceHandle {
	policy := mergePolicy(handle.policy, override)
	handle.policy = policy
	handle.breaker = handle.breakers.get(breakerSettings{policy.Dependency, policy.Failures, policy.Cooldown})
	return handle
}

// WithTransient sets the feature's retry decision on a copy of the handle.
func (handle ServiceHandle) WithTransient(transient Transient) ServiceHandle {
	handle.transient = transient
	return handle
}

// CallService runs a generated method with the handle's resilience and reporting.
func CallService[T any](ctx context.Context, handle ServiceHandle, repeatable bool, call func(context.Context) (T, error)) (T, error) {
	return RunService(ctx, handle.policy, handle.breaker, repeatable, call, handle.transient)
}

type breakerSettings struct {
	dependency string
	failures   int
	cooldown   time.Duration
}

type breakerSet struct {
	mutex sync.Mutex
	items map[breakerSettings]*Breaker
}

func newBreakerSet() *breakerSet { return &breakerSet{items: map[breakerSettings]*Breaker{}} }

func (set *breakerSet) get(settings breakerSettings) *Breaker {
	set.mutex.Lock()
	defer set.mutex.Unlock()
	if set.items[settings] == nil {
		set.items[settings] = NewBreaker(settings.failures, settings.cooldown)
	}
	return set.items[settings]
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

func (runtime *Runtime) serviceContext(ctx context.Context) context.Context {
	if deadline, bounded := sagaDeadline(ctx); bounded {
		wallDeadline := time.Now().Add(deadline.Sub(runtime.Deps.Clock.Now()))
		if original, mapped := ctx.Value(serviceDeadlineContext{}).(serviceDeadline); mapped {
			wallDeadline = original.wall
			if candidate := time.Now().Add(original.clock.Sub(runtime.Deps.Clock.Now())); candidate.Before(wallDeadline) {
				wallDeadline = candidate
			}
		} else {
			ctx = context.WithValue(ctx, serviceDeadlineContext{}, serviceDeadline{wall: wallDeadline, clock: deadline})
		}
		ctx = context.WithValue(ctx, deadlineContext{}, wallDeadline)
	}
	return ctx
}

type serviceDeadlineContext struct{}

type serviceDeadline struct {
	wall  time.Time
	clock time.Time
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

// NewOutsideHTTPClient builds the transport for a generated HTTP client.
func NewOutsideHTTPClient(sources ...oauth2.TokenSource) *http.Client {
	transport := platform.ServiceHTTPTransport()
	if len(sources) != 0 && sources[0] != nil {
		transport = &oauth2.Transport{Source: sources[0], Base: transport}
	}
	return &http.Client{Transport: transport, CheckRedirect: serviceCheckRedirect}
}

func serviceCheckRedirect(request *http.Request, via []*http.Request) error {
	repeatable := request.Context().Value(repeatableCallKey{})
	if repeatable == false || repeatable != true && (request.Response.StatusCode == http.StatusTemporaryRedirect || request.Response.StatusCode == http.StatusPermanentRedirect) {
		return http.ErrUseLastResponse
	}
	if len(via) > 10 {
		return errors.New("stopped after 10 redirects")
	}
	if len(via) != 0 && !sameOrigin(via[0].URL, request.URL) {
		return http.ErrUseLastResponse
	}
	return nil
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
	if err != nil || response.StatusCode != http.StatusUnauthorized {
		return response, err
	}
	transport.mutex.Lock()
	if transport.source == source {
		transport.source = &authTokenSource{source: transport.credentials.For(transport.audience)}
	}
	source = transport.source
	transport.mutex.Unlock()
	if original.Context().Value(repeatableCallKey{}) != true || original.Body != nil && original.GetBody == nil {
		return response, nil
	}
	_ = response.Body.Close()
	return call(source)
}

// NewAuthenticatedHTTPClient shares an audience token source across calls.
func NewAuthenticatedHTTPClient(credentials platform.Credentials, audience string) *http.Client {
	base := platform.ServiceHTTPTransport()
	transport := &serviceAuthTransport{credentials: credentials, audience: audience, transport: base, source: &authTokenSource{source: credentials.For(audience)}}
	return &http.Client{Transport: transport, CheckRedirect: serviceCheckRedirect}
}

func sameOrigin(first, second *url.URL) bool {
	return strings.EqualFold(first.Scheme, second.Scheme) && strings.EqualFold(first.Host, second.Host)
}

// RunService applies a typed handle's timeout, retry and breaker policies.
func RunService[T any](ctx context.Context, policy Policy, breaker *Breaker, repeatable bool, call func(context.Context) (T, error), transients ...Transient) (T, error) {
	metrics, _ := ctx.Value(metricRuntimeKey{}).(*Runtime)
	return runService(ctx, metrics, policy, breaker, repeatable, call, transients...)
}

func runService[T any](ctx context.Context, metrics *Runtime, policy Policy, breaker *Breaker, repeatable bool, call func(context.Context) (T, error), transients ...Transient) (T, error) {
	var zero T
	if ctx.Err() != nil {
		return zero, fmt.Errorf("%w: %w", platform.ErrTimeout, ctx.Err())
	}
	transient := DefaultTransient
	if len(transients) != 0 && transients[0] != nil {
		transient = transients[0]
	}
	sagaCall := StepKey(ctx) != ""
	executionContext := ctx
	deadline, bounded := sagaDeadline(ctx)
	if sagaCall {
		executionContext = context.WithoutCancel(ctx)
	}
	var cancelDeadline context.CancelCauseFunc
	if bounded {
		executionContext, cancelDeadline = context.WithCancelCause(executionContext)
		defer cancelDeadline(nil)
	}
	remaining := func() time.Duration {
		if !bounded {
			return time.Duration(1<<63 - 1)
		}
		return time.Until(deadline)
	}
	started := time.Now()
	var elapsed time.Duration
	var policies []failsafe.Policy[T]
	if repeatable && policy.Attempts > 1 {
		maximum := min(policy.Max, math.MaxInt64/2)
		if maximum <= 0 {
			maximum = math.MaxInt64 / 2
		}
		// Center the library's ±20% jitter above Base and leave room below Max.
		maximum -= (maximum-1)/6 + 1
		base := min(policy.Base, maximum)
		base += min(base/4, maximum-base)
		retry := retrypolicy.NewBuilder[T]().
			HandleIf(func(_ T, err error) bool { return !errors.Is(err, errDeadline) && transient(MapServiceError(err)) }).
			WithMaxRetries(policy.Attempts-1).WithBackoff(base, maximum).WithJitterFactor(.2)
		if bounded || metrics != nil {
			retry.OnRetryScheduled(func(event failsafe.ExecutionScheduledEvent[T]) {
				elapsed = time.Since(started)
				if bounded && event.Delay >= remaining() {
					cancelDeadline(errDeadline)
				}
			})
		}
		if metrics != nil {
			retry.OnRetry(func(event failsafe.ExecutionEvent[T]) {
				outcome := "retry"
				if errors.Is(event.LastError(), circuitbreaker.ErrOpen) {
					outcome = "open"
				}
				metrics.recordOutside(ctx, elapsed, policy.Dependency, outcome)
				started, elapsed = time.Now(), 0
			})
		}
		policies = append(policies, retry.Build())
	}
	if policy.Timeout > 0 {
		policies = append(policies, timeout.New[T](policy.Timeout))
	}
	result, err := failsafe.With(policies...).ComposeAny(breaker.policy).WithContext(executionContext).GetWithExecution(func(execution failsafe.Execution[T]) (T, error) {
		callContext := execution.Context()
		if sagaCall {
			callContext = ctx
		}
		limit := policy.Timeout
		if bounded {
			left := remaining()
			if left <= 0 {
				return zero, errDeadline
			}
			if limit <= 0 || left < limit {
				limit = left
			}
		}
		if limit > 0 && sagaCall {
			var cancel context.CancelFunc
			callContext, cancel = context.WithTimeout(callContext, limit)
			defer cancel()
		}
		callContext = context.WithValue(callContext, repeatableCallKey{}, repeatable)
		result, callError := call(callContext)
		return result, MapServiceError(callError)
	})
	if metrics != nil {
		outcome := "failed"
		switch {
		case errors.Is(err, circuitbreaker.ErrOpen):
			outcome = "open"
		case err == nil:
			outcome = "ok"
		}
		if elapsed == 0 {
			elapsed = time.Since(started)
		}
		metrics.recordOutside(ctx, elapsed, policy.Dependency, outcome)
	}
	if errors.Is(err, circuitbreaker.ErrOpen) {
		return zero, ErrBreakerOpen
	}
	if errors.Is(context.Cause(executionContext), errDeadline) {
		return zero, errDeadline
	}
	if bounded && err != nil && !time.Now().Before(deadline) {
		return zero, errDeadline
	}
	return result, MapServiceError(err)
}

// Ensure accepts an existing outside definition only when it matches the requested value.
func Ensure[T any](ctx context.Context, desired T, create func(context.Context, T) error, read func(context.Context, T) (T, error), same func(T, T) bool) error {
	write := func(ctx context.Context) (string, error) {
		err := create(ctx, desired)
		if !errors.Is(err, platform.ErrConflict) {
			return "accepted", err
		}
		actual, err := read(ctx, desired)
		if err != nil {
			return "", err
		}
		if !same(actual, desired) {
			return "refused", fmt.Errorf("%w: outside definition differs", platform.ErrConflict)
		}
		return "same", nil
	}
	recorder, ok := ctx.Value(ensureIntentKey{}).(ensureIntentRecorder)
	if !ok {
		_, err := write(ctx)
		return err
	}
	intent := recorder.intent
	if intent.Desired != nil {
		var stored T
		if err := json.Unmarshal(intent.Desired, &stored); err != nil {
			return err
		}
		return recorder.store.WithEnsureIntent(ctx, intent, true, func(ctx context.Context) error {
			actual, err := read(ctx, stored)
			switch {
			case errors.Is(err, platform.ErrNotFound):
				return recorder.store.DeleteEnsureIntent(ctx, intent)
			case err != nil:
				return err
			case same(actual, stored):
				return recorder.close(ctx, intent, "reconciled")
			default:
				return recorder.close(ctx, intent, "unconfirmed")
			}
		})
	}
	raw, err := json.Marshal(desired)
	if err != nil {
		return err
	}
	var canonical any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&canonical); err != nil {
		return err
	}
	intent.Desired = raw
	// Region and tenant scope the intent separately from its stable audit subject.
	intent.DefinitionHash = Fingerprint(struct {
		Feature string
		Desired any
	}{intent.Feature, canonical})
	return recorder.store.WithEnsureIntent(ctx, intent, false, func(ctx context.Context) error {
		if err := recorder.store.SaveEnsureIntent(ctx, intent); err != nil {
			return err
		}
		outcome, err := write(ctx)
		if errors.Is(err, platform.ErrRejected) {
			outcome = "refused"
		} else if err != nil && outcome != "refused" {
			return err
		}
		if closeErr := recorder.close(ctx, intent, outcome); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	})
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
	scope, _ := ctx.Value(featureScopeKey{}).(featureScope)
	ctx = runtime.metricContext(ctx, scope)
	result, err := RunService(ctx, policy, runtime.Breaker(policy.Dependency, policy.Failures, policy.Cooldown), true, call)
	if err != nil {
		runtime.recordAbsorbed(ctx, "optional")
	}
	return result, err == nil
}
