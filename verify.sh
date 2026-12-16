#!/usr/bin/env bash
set -euo pipefail

readonly GOLANGCI_LINT_VERSION=v2.16.0
readonly STATICCHECK_VERSION=v0.8.2

export GOPROXY=off GOFLAGS=-mod=readonly GOTOOLCHAIN=local
export LC_ALL=C

cd "$(dirname "$0")"
module_dir=$(pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

(
    cd ..
    base=$(git merge-base main HEAD)
    git diff --exit-code "$base" HEAD -- checkout/ go.mod go.sum
    changes=$(git status --porcelain --untracked-files=all -- checkout/ go.mod go.sum)
    if [[ -n "$changes" ]]; then
        printf 'Protected paths have local changes:\n%s\n' "$changes" >&2
        exit 1
    fi
)

test_names() {
    find "$@" -type f -name '*_test.go' -exec sed -nE \
        's/^func[[:blank:]]+(Test([A-Z0-9_][[:alnum:]_]*)?)[[:blank:]]*\(.*/\1/p' {} + |
        sed '/^TestMain$/d' | sort -u
}

test_names ../checkout/arms/b/{factory,cmd,features,service} > "$scratch/way-b"
test_names . > "$scratch/module"
sed -nE 's/^\| `(Test[[:alnum:]_]*)` \|.*/\1/p' DEFERRED_TESTS.md | sort -u > "$scratch/deferred"
comm -12 "$scratch/way-b" "$scratch/module" > "$scratch/copied"
comm -23 "$scratch/way-b" "$scratch/module" > "$scratch/uncopied"
comm -12 "$scratch/uncopied" "$scratch/deferred" > "$scratch/listed"
comm -23 "$scratch/uncopied" "$scratch/deferred" > "$scratch/missing"
comm -12 "$scratch/deferred" "$scratch/module" > "$scratch/already-copied"
comm -23 "$scratch/deferred" "$scratch/way-b" > "$scratch/unknown"
awk '
    /^## / { deferred = ($0 == "## Deferred to M1") }
    deferred && /^\|/ && !/^\| Test \|/ && !/^\|[-:|[:space:]]+$/ { print }
' DEFERRED_TESTS.md > "$scratch/m1-rows"
printf 'Way-B tests: %d total, %d copied, %d listed, %d missing\n' \
    "$(wc -l < "$scratch/way-b")" "$(wc -l < "$scratch/copied")" \
    "$(wc -l < "$scratch/listed")" "$(wc -l < "$scratch/missing")"
if [[ -s "$scratch/missing" ]]; then
    printf 'Unaccounted way-B tests:\n' >&2
    cat "$scratch/missing" >&2
    exit 1
fi
if [[ -s "$scratch/already-copied" || -s "$scratch/unknown" || -s "$scratch/m1-rows" ]]; then
    for problem in already-copied unknown m1-rows; do
        if [[ -s "$scratch/$problem" ]]; then
            printf 'Invalid DEFERRED_TESTS.md entries (%s):\n' "$problem" >&2
            cat "$scratch/$problem" >&2
        fi
    done
    exit 1
fi

awk -F ' *[|] *' '
    /^## / { replaced = ($0 == "## Replaced, not ported") }
    replaced && /^\|/ && !/^\| Test \|/ && !/^\|[-:|[:space:]]+$/ {
        if (NF == 7 && $6 == "M3, P3-T-16" &&
            ($2 == "`TestAProviderOutageIsRetriedAndAFailureLeavesNoTrace`" ||
             $2 == "`TestRecommendationsAreOptionalAndThePriceIsNot`" ||
             $2 == "`TestTheBreakerOpensAndFailsFast`")) { next }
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
    cp -R "$module_dir/." "$scratch/$copy/"
done
(cd "$scratch/first" && GOFLAGS=-mod=mod go mod tidy)
diff -u go.mod "$scratch/first/go.mod"
diff -u go.sum "$scratch/first/go.sum"
echo "Module files are tidy."

# Separate copies start without generated schema or feature files.
for copy in first second; do
    find "$scratch/$copy" -type f -name zz_generated.go -delete
    find "$scratch/$copy/store/tables" "$scratch/$copy/store/internal/sqlc" -type f \( -name 'zz_*' -o -name '*.sql.go' \) -delete
    (cd "$scratch/$copy" && go generate .)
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
