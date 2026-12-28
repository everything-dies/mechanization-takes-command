package integration

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type postgresBoundary struct {
	query       string
	beforeQuery bool
	afterCommit bool
	armed       <-chan struct{}
	reached     chan struct{}
	release     chan struct{}
	claimed     atomic.Bool
}

func (boundary *postgresBoundary) matches(query string) bool {
	if !strings.Contains(query, boundary.query) {
		return false
	}
	if boundary.armed == nil {
		return true
	}
	select {
	case <-boundary.armed:
		return true
	default:
		return false
	}
}

func newPostgresBoundary(query string) *postgresBoundary {
	return &postgresBoundary{query: query, reached: make(chan struct{}), release: make(chan struct{})}
}

func (boundary *postgresBoundary) hold(ctx context.Context) bool {
	if !boundary.claimed.CompareAndSwap(false, true) {
		return true
	}
	close(boundary.reached)
	select {
	case <-boundary.release:
		return true
	case <-ctx.Done():
		return false
	}
}

func startPostgresProxy(test *testing.T, pool *pgxpool.Pool, boundary *postgresBoundary) (string, func()) {
	test.Helper()
	config := pool.Config().ConnConfig
	upstream := net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port)))
	listener, err := (&net.ListenConfig{}).Listen(test.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		test.Fatal(err)
	}
	ctx, cancel := context.WithCancel(test.Context())
	var connections sync.WaitGroup
	connections.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() {
				defer func() { _ = client.Close() }()
				server, err := (&net.Dialer{}).DialContext(ctx, "tcp", upstream)
				if err != nil {
					if ctx.Err() == nil {
						test.Errorf("dial proxy database: %v", err)
					}
					return
				}
				defer func() { _ = server.Close() }()
				proxyPostgres(ctx, client, server, boundary)
			})
		}
	})
	stop := sync.OnceFunc(func() {
		cancel()
		_ = listener.Close()
		connections.Wait()
	})
	test.Cleanup(stop)
	return listener.Addr().String(), stop
}

func proxyPostgres(ctx context.Context, client, server net.Conn, boundary *postgresBoundary) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() {
		_ = client.Close()
		_ = server.Close()
	})
	defer stop()

	fromClient := pgproto3.NewBackend(client, client)
	fromServer := pgproto3.NewFrontend(server, server)
	if err := proxyPostgresStartup(fromClient, fromServer); err != nil {
		return
	}
	var holdCommitReply atomic.Bool
	var relay sync.WaitGroup
	relay.Go(func() {
		defer cancel()
		statements, portals := map[string]string{}, map[string]string{}
		touched := false
		for {
			msg, err := fromClient.Receive()
			if err != nil {
				return
			}
			var query string
			switch msg := msg.(type) {
			case *pgproto3.Parse:
				statements[msg.Name] = msg.Query
			case *pgproto3.Bind:
				portals[msg.DestinationPortal] = statements[msg.PreparedStatement]
			case *pgproto3.Execute:
				query = portals[msg.Portal]
			case *pgproto3.Query:
				query = msg.String
			}
			if boundary.matches(query) {
				touched = true
				if boundary.beforeQuery && !boundary.hold(ctx) {
					return
				}
			}
			switch strings.ToUpper(strings.TrimSpace(query)) {
			case "COMMIT":
				if touched && !boundary.beforeQuery {
					if boundary.afterCommit {
						holdCommitReply.Store(true)
					} else if !boundary.hold(ctx) {
						return
					}
				}
				touched = false
			case "ROLLBACK":
				touched = false
			}
			fromServer.Send(msg)
			if err := fromServer.Flush(); err != nil {
				return
			}
		}
	})
	relay.Go(func() {
		defer cancel()
		for {
			msg, err := fromServer.Receive()
			if err != nil {
				return
			}
			if done, ok := msg.(*pgproto3.CommandComplete); ok && string(done.CommandTag) == "COMMIT" &&
				holdCommitReply.Swap(false) && !boundary.hold(ctx) {
				return
			}
			fromClient.Send(msg)
			if err := fromClient.Flush(); err != nil {
				return
			}
		}
	})
	relay.Wait()
}

// Startup is sequential because the server's authentication type determines how pgproto3 reads the next client message.
func proxyPostgresStartup(client *pgproto3.Backend, server *pgproto3.Frontend) error {
	startup, err := client.ReceiveStartupMessage()
	if err != nil {
		return err
	}
	server.Send(startup)
	if err := server.Flush(); err != nil {
		return err
	}
	if _, ok := startup.(*pgproto3.CancelRequest); ok {
		return errors.New("forwarded cancellation")
	}
	for {
		msg, err := server.Receive()
		if err != nil {
			return err
		}
		client.Send(msg)
		if err := client.Flush(); err != nil {
			return err
		}
		switch msg.(type) {
		case *pgproto3.ReadyForQuery:
			return nil
		case *pgproto3.ErrorResponse:
			return errors.New("PostgreSQL rejected startup")
		case *pgproto3.AuthenticationSASL, *pgproto3.AuthenticationSASLContinue, *pgproto3.AuthenticationMD5Password,
			*pgproto3.AuthenticationCleartextPassword:
			if err := client.SetAuthType(server.GetAuthType()); err != nil {
				return err
			}
			response, err := client.Receive()
			if err != nil {
				return err
			}
			server.Send(response)
			if err := server.Flush(); err != nil {
				return err
			}
		}
	}
}
