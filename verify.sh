#!/usr/bin/env bash
set -euo pipefail

export GOPROXY=off GOFLAGS=-mod=readonly GOTOOLCHAIN=local
export LC_ALL=C

cd "$(dirname "$0")"
module_dir=$(pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Follow test dependencies too, including external test packages and shared fixtures.
module=$(go list -m)
go list -deps -test . ./cmd/mtc/... ./factory/... ./genruntime/... ./internal/... ./outbox/... ./platform/... ./store |
    awk -v prefix="$module/" '
        index($1, prefix) == 1 && substr($1, length(prefix)+1) ~ /^(examples|features|services|flags|store\/(tables|migrations|internal)|app|service|lib|integration|cmd\/host)(\/|$)/ {
            print "Core depends on " $1 > "/dev/stderr"
            invalid = 1
        }
        END { exit invalid }
    '
echo "Core packages and tests are independent of examples."

go tool mtc -check-imports
git diff --binary > "$scratch/before-generation"
go generate ./...
git diff --binary > "$scratch/after-generation"
if ! cmp -s "$scratch/before-generation" "$scratch/after-generation"; then
    printf 'Generation changed tracked files.\n' >&2
    exit 1
fi

find . -type f -name '*_test.go' -exec awk '
    /^func[[:blank:]]+Test[[:alnum:]_]*[[:blank:]]*\(/ {
        pkg = FILENAME
        sub(/^\.\//, "", pkg)
        if (!sub(/\/[^\/]+$/, "", pkg)) pkg = "."
        sub(/\(.*/, "", $2)
        print pkg, $2
    }
' {} + | sort > "$scratch/tests"
comm -23 tools/split-test-ledger.txt "$scratch/tests" > "$scratch/missing"
if [[ -s "$scratch/missing" ]]; then
    printf 'Missing split tests:\n' >&2
    cat "$scratch/missing" >&2
    exit 1
fi

cut -d ' ' -f 2 "$scratch/tests" | sort -u > "$scratch/module"
awk -F ' *[|] *' '
    /^## / { replaced = ($0 == "## Replaced, not ported") }
    replaced && /^\|/ && !/^\| Test \|/ && !/^\|[-:|[:space:]]+$/ {
        if (NF != 7 || $6 !~ /^`Test[[:alnum:]_]+`$/) {
            print "Invalid replacement coverage: " $0 > "/dev/stderr"
            invalid = 1
        } else {
            print substr($6, 2, length($6) - 2)
        }
    }
    END { exit invalid }
' DEFERRED_TESTS.md | sort -u > "$scratch/covered"
comm -23 "$scratch/covered" "$scratch/module" > "$scratch/missing-coverage"
if [[ -s "$scratch/missing-coverage" ]]; then
    printf 'Missing parking tests:\n' >&2
    cat "$scratch/missing-coverage" >&2
    exit 1
fi

for copy in first second; do
    mkdir "$scratch/$copy"
    cp -R "$module_dir"/* "$scratch/$copy/"
done
(cd "$scratch/first" && GOFLAGS=-mod=mod go mod tidy)
diff -u go.mod "$scratch/first/go.mod"
diff -u go.sum "$scratch/first/go.sum"
echo "Module files are tidy."

# Separate copies start without generated schema or feature files.
for copy in first second; do
    find "$scratch/$copy" -type f -name zz_generated.go -delete
    for consumer in "$scratch/$copy" "$scratch/$copy/internal/testconsumer"; do
        find "$consumer/store/core-schema" -type f -name '*.sql' -delete
        find "$consumer/store/tables" "$consumer/store/internal/sqlc" -type f \( -name 'zz_*' -o -name '*.sql.go' \) -delete
        (cd "$consumer" && go generate .)
    done
done
diff -r "$scratch/first" "$scratch/second"

go build ./...
go vet ./...
go test -race -p 1 -count=1 ./...

dependencies=$(go list -deps -test ./...)
if [[ "$dependencies" == *contracts-experiment/checkout* ]]; then
    printf '%s\n' "The module depends on contracts-experiment/checkout." >&2
    exit 1
fi

echo "VERIFY PASSED"
