package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform/repro"
)

func loadReproBundles(args []string) ([]repro.Bundle, error) {
	if len(args) == 0 {
		return nil, errors.New("at least one repro bundle is required")
	}
	bundles := make([]repro.Bundle, 0, len(args))
	for _, path := range args {
		bundle, err := repro.LoadBundle(path)
		if err != nil {
			return nil, err
		}
		bundles = append(bundles, bundle)
	}
	return bundles, nil
}

func runReproTS(args []string, out io.Writer) error {
	bundles, err := loadReproBundles(args)
	if err != nil {
		return err
	}
	return repro.WriteTSFixture(out, bundles...)
}

func runReproSQL(args []string, order string, onConflict bool, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("exactly one repro bundle is required")
	}
	bundles, err := loadReproBundles(args)
	if err != nil {
		return err
	}
	opts := repro.SQLOptions{OnConflictDoNothing: onConflict}
	if order != "" {
		for _, table := range strings.Split(order, ",") {
			opts.TableOrder = append(opts.TableOrder, strings.TrimSpace(table))
		}
	}
	return repro.WriteSQL(out, bundles[0], opts)
}

func runReproServe(args []string, addr string, out io.Writer) error {
	bundles, err := loadReproBundles(args)
	if err != nil {
		return err
	}
	handler, err := repro.NewMockHandler(bundles...)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		return err
	}
	url := "http://" + listener.Addr().String()
	if _, err = fmt.Fprintf(out, "Listening on %s\nInventory: %s/__mtc_repro\n", url, url); err != nil {
		return errors.Join(err, listener.Close())
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	return server.Serve(listener)
}
