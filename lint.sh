#!/usr/bin/env bash
set -euo pipefail

export GOFLAGS=-mod=readonly GOTOOLCHAIN=local GOWORK=off

cd "$(dirname "$0")"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Build from the pinned modules so offline runs need no latest-version lookup.
build_linter() {
    local module=$1 name=$2
    go mod download "$module"
    go build -C "$(go env GOMODCACHE)/$module" -o "$scratch/$name" "./cmd/$name"
}

build_linter github.com/golangci/golangci-lint/v2@v2.16.0 golangci-lint
build_linter honnef.co/go/tools@v0.8.2 staticcheck
config="$PWD/.golangci.yml"
for module in . examples/parking; do
    echo "Linting $module"
    (
        cd "$module"
        "$scratch/golangci-lint" run --config "$config" ./...
        "$scratch/staticcheck" -checks all ./...
    )
done
echo "LINT PASSED"
