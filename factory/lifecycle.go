package factory

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

// Service exposes the HTTP handler and pull subscriptions for a host to serve after Start.
type Service struct {
	HTTP          http.Handler
	Subscriptions map[string]platform.Subscription
	// Start runs the start-up checks and starts background work. The host can serve when it returns nil.
	Start func(context.Context) error
	// Stop closes background admission and waits for accepted work within the context.
	Stop func(context.Context) error

	mux     *http.ServeMux
	workers []serviceWorkers
}

type serviceWorkers interface {
	start()
	close()
	wait()
}

// Mount adds one generated feature to a service.
type Mount func(runtime *Runtime, service *Service) error

// Build mounts features on one runtime without doing I/O or starting workers.
func Build(deps platform.Dependencies, mounts ...Mount) (Service, error) {
	runtime := New(deps)
	mux := http.NewServeMux()
	service := Service{
		HTTP: mux, mux: mux,
		Subscriptions: map[string]platform.Subscription{},
	}
	for _, mount := range mounts {
		if err := mount(runtime, &service); err != nil {
			return Service{}, err
		}
	}
	var mutex sync.Mutex
	var starting sync.WaitGroup
	var cancelStart context.CancelFunc
	var stopped, jobsAttempted bool
	var stopError error
	drained := make(chan struct{})
	service.Start = func(ctx context.Context) (err error) {
		mutex.Lock()
		if cancelStart != nil || stopped {
			mutex.Unlock()
			return errors.New("the service has already started or stopped")
		}
		startContext, cancel := context.WithCancel(ctx)
		cancelStart = cancel
		starting.Add(1)
		mutex.Unlock()
		defer func() {
			if err != nil {
				cancel()
			}
			starting.Done()
			if err != nil {
				if cleanupError := service.Stop(context.WithoutCancel(ctx)); cleanupError != nil {
					err = errors.Join(err, cleanupError)
				}
			}
		}()

		if store, ok := deps.Store.(interface{ CheckSessionMode(context.Context) error }); ok {
			if err := store.CheckSessionMode(startContext); err != nil {
				return err
			}
		}
		if err := runtime.Recover(startContext); err != nil {
			return err
		}
		if err := startContext.Err(); err != nil {
			return err
		}
		if deps.Jobs != nil {
			jobsAttempted = true
			if err := deps.Jobs.Start(startContext); err != nil {
				return err
			}
		}
		mutex.Lock()
		defer mutex.Unlock()
		if stopped {
			return errors.New("the service has stopped")
		}
		if err := startContext.Err(); err != nil {
			return err
		}
		for _, workers := range service.workers {
			workers.start()
		}
		return nil
	}
	service.Stop = func(ctx context.Context) error {
		mutex.Lock()
		if !stopped {
			stopped = true
			if cancelStart != nil {
				cancelStart()
			}
			for _, workers := range service.workers {
				workers.close()
			}
			go func() {
				starting.Wait()
				if jobsAttempted {
					stopError = deps.Jobs.Stop(context.WithoutCancel(ctx))
				}
				for _, workers := range service.workers {
					workers.wait()
				}
				close(drained)
			}()
		}
		mutex.Unlock()
		select {
		case <-drained:
			return stopError
		default:
		}
		select {
		case <-drained:
			return stopError
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return service, nil
}
