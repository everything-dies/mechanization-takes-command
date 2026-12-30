#!/usr/bin/env bash
set -euo pipefail
export GOWORK=off GOTOOLCHAIN=local
cd "$(dirname "$0")/.."
repo=$PWD
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
core=$(go list -m)
version=v0.1.0-test
proxy="$scratch/proxy/$core/@v"
mkdir -p "$proxy" "$scratch/app"
printf '%s\n' "$version" > "$proxy/list"
printf '{"Version":"%s","Time":"2000-01-01T00:00:00Z"}\n' "$version" > "$proxy/$version.info"
cp go.mod "$proxy/$version.mod"

# Use Go's module zip rules, in particular the exclusion of nested modules.
cat > "$scratch/pack.go" <<'GO'
package main

import (
    "os"
    "golang.org/x/mod/module"
    "golang.org/x/mod/zip"
)

func main() {
    m := module.Version{Path: os.Args[1], Version: os.Args[2]}
    if err := zip.CreateFromDir(os.Stdout, m, "."); err != nil {
        panic(err)
    }
}
GO
go run "$scratch/pack.go" "$core" "$version" > "$proxy/$version.zip"

go build -o "$scratch/mtc-bin" ./cmd/mtc

# A fresh cache prevents a previous build of the same test version from winning.
downloads=$(go env GOMODCACHE)/cache/download
proxy_tail=${MTC_CONSUMER_PROXY_FALLBACK:-}
export GOPROXY="file://$scratch/proxy,file://$downloads${proxy_tail:+,$proxy_tail}"
export GOMODCACHE="$scratch/cache" GOSUMDB=off GOFLAGS=-modcacherw
cd "$scratch/app"
go mod init example.com/minimal-app
go mod edit -require="$core@$version" -tool="$core/cmd/mtc" -tool=github.com/sqlc-dev/sqlc/cmd/sqlc
go mod tidy
cp -R "$repo/tools/testdata/minimal/." .
GOFLAGS="-modcacherw -mod=mod" go generate ./...
go mod tidy
test "$(go list -m -f '{{.Version}} {{if .Replace}}replacement{{else}}proxy{{end}}' "$core")" = "$version proxy"
go build ./...
go test -count=1 -v .
echo "CONSUMER PASSED ($core@$version via file proxy)"

"$scratch/mtc-bin" -init example.com/init-smoke -init-dir "$scratch/init-app" -mtc-version "$version"
cd "$scratch/init-app"
go mod tidy
GOFLAGS="-modcacherw -mod=mod" go generate ./...
go mod tidy
test "$(go list -m -f '{{.Version}} {{if .Replace}}replacement{{else}}proxy{{end}}' "$core")" = "$version proxy"
go build ./...
go vet ./...
echo "INIT CONSUMER PASSED ($core@$version via file proxy)"
