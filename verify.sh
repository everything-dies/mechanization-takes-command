#!/usr/bin/env bash
set -euo pipefail

readonly GOLANGCI_LINT_VERSION=v2.16.0
readonly STATICCHECK_VERSION=v0.8.2

export GOPROXY=off GOFLAGS=-mod=mod GOTOOLCHAIN=local

cd "$(dirname "$0")"
module_dir=$(pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Separate copies start without any generated wiring.
for copy in first second; do
    mkdir "$scratch/$copy"
    cp -R "$module_dir/." "$scratch/$copy/"
    find "$scratch/$copy" -type f -name zz_generated.go -delete
done
for copy in first second; do
    (cd "$scratch/$copy" && go generate .)
done
diff -r "$scratch/first" "$scratch/second"

go build ./...
go vet ./...
go test -race -count=1 ./...

dependencies=$(go list -deps -test ./...)
if [[ "$dependencies" == *contracts-experiment/checkout* ]]; then
    printf '%s\n' "The module depends on contracts-experiment/checkout." >&2
    exit 1
fi

(cd .. && git diff --exit-code -- checkout/ go.mod go.sum)
echo "VERIFY PASSED"
