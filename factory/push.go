package factory

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// PushIngress declares a POST route and its configured protocol.
type PushIngress struct {
	Route    string
	Protocol string
}

type pushAttemptStore interface {
	RecordPushFailure(ctx context.Context, tenant string, topic string, id string) (int, error)
}

func (runtime *Runtime) registerPush(service *Service, consumer Consumer, push PushIngress, feature featureMount, routes ...string) error {
	path, ok := strings.CutPrefix(push.Route, "POST ")
	if !ok || !strings.HasPrefix(path, "/") {
		return fmt.Errorf("feature %q: push ingress needs a POST route", feature.name)
	}
	if feature.skipMissingQueue {
		return fmt.Errorf("feature %q: skipMissingQueue cannot be used with push ingress", feature.name)
	}
	if push.Protocol == "" {
		push.Protocol = "cloudevents"
	}
	consumer.push = true
	options := "OPTIONS " + path
	feature.pushIngress = true
	feature.mount = func(active *Service) error {
		protocol := runtime.Deps.PushProtocols[push.Protocol]
		if protocol == nil {
			return fmt.Errorf("feature %q requires push protocol %q", feature.name, push.Protocol)
		}
		if runtime.Deps.Queue == nil {
			return fmt.Errorf("feature %q requires a dead letter queue", feature.name)
		}
		if _, ok := runtime.Deps.Store.(pushAttemptStore); !ok {
			return fmt.Errorf("feature %q requires a push attempt store", feature.name)
		}
		handler := runtime.pushHandler(consumer, protocol)
		if err := active.route(push.Route, handler); err != nil {
			return err
		}
		return active.route(options, handler)
	}
	return service.declare(feature, append(routes, push.Route, options)...)
}

func (runtime *Runtime) pushHandler(consumer Consumer, protocol platform.PushProtocol) http.HandlerFunc {
	handle := runtime.Handler(consumer)
	return func(writer http.ResponseWriter, request *http.Request) {
		started := time.Now()
		ctx := runtime.metricContext(Trace(request.Context(), request), featureScope{name: consumer.name})
		traceID := platform.TraceID(ctx)
		writer.Header().Set(platform.TraceHeader, traceID)
		request = request.WithContext(ctx)
		if request.Method == http.MethodOptions {
			runtime.recordHandshake(ctx, started, runtime.confirmPush(writer, request, protocol, nil))
			return
		}
		if request.Body != nil {
			request.Body = http.MaxBytesReader(writer, request.Body, 1<<20)
		}
		envelope, err := protocol.Decode(ctx, request)
		var status int
		switch {
		case err != nil:
			status = pushProtocolStatus(err)
			writer.WriteHeader(status)
			runtime.Log(ctx, "push.decode", "", status, nil)
		case envelope.Handshake != nil:
			runtime.recordHandshake(ctx, started, runtime.confirmPush(writer, request, protocol, envelope.Handshake))
			return
		case envelope.Message.ID == "" || envelope.Message.Attempt < 0:
			status = http.StatusBadRequest
			writer.WriteHeader(status)
			runtime.Log(ctx, "push.decode", "", status, nil)
		default:
			message := envelope.Message
			message.Topic, message.TraceID = consumer.Topic, traceID
			status = pushStatus(handle(ctx, message))
			writer.WriteHeader(status)
		}
		runtime.recordRequest(ctx, started, status)
	}
}

func (runtime *Runtime) confirmPush(writer http.ResponseWriter, request *http.Request, protocol platform.PushProtocol, handshake *platform.PushHandshake) int {
	status := http.StatusOK
	err := protocol.Confirm(request.Context(), request, handshake, writer)
	if err != nil {
		status = pushProtocolStatus(err)
		writer.WriteHeader(status)
	}
	runtime.Log(request.Context(), "push.handshake", "", 0, nil)
	return status
}

// Consumer failures always ask the sender to retry, even if a failed dead letter returns a protocol error.
func pushStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	return http.StatusServiceUnavailable
}

func pushProtocolStatus(err error) int {
	switch {
	case errors.Is(err, platform.ErrUnauthenticated):
		return http.StatusUnauthorized
	case errors.Is(err, platform.ErrMalformedPush):
		return http.StatusBadRequest
	default:
		return pushStatus(err)
	}
}
