package main

import (
	"go/parser"
	"go/token"
	"testing"
)

func FuzzContractASTGuardrails(f *testing.F) {
	f.Add(`package p
import "context"
func F(ctx context.Context) error { return nil }`)
	f.Add(`package p
import "net/http"
var _ = http.StatusOK`)
	f.Add(`package p
import "time"
func F() time.Time { return time.Now() }`)
	f.Add(`package p
import "time"
func F() { time.Sleep(time.Second) }`)
	f.Add(`package p
import (
	"database/sql"
	"os/exec"
)
var _ = sql.ErrNoRows
var _ = exec.ErrNotFound`)
	f.Add(`package p
import (
	"context"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)
func Steps(ctx context.Context, env factory.Env) error {
	_ = env.Clock.Now()
	return platform.ErrNotFound
}`)

	f.Fuzz(func(t *testing.T, src string) {
		positions := token.NewFileSet()
		file, err := parser.ParseFile(positions, "contracts.go", src, 0)
		if err != nil {
			return
		}
		_ = checkContractImports("contracts.go", file.Imports, "example.com/app")
		_ = checkRuntimeClock(positions, file)
	})
}
