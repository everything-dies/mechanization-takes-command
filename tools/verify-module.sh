# Shared by the core and parking verification entry points.
export GOPROXY=off GOFLAGS=-mod=readonly GOTOOLCHAIN=local GOWORK=off LC_ALL=C
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

verify_module() {
    local consumer=$1
    find . -name examples -prune -o -type f -name '*_test.go' -exec awk '
        /^func[[:blank:]]+Test[[:alnum:]_]*[[:blank:]]*\(/ {
            pkg = FILENAME
            sub(/^\.\//, "", pkg)
            if (!sub(/\/[^\/]+$/, "", pkg)) pkg = "."
            sub(/\(.*/, "", $2)
            print pkg, $2
        }
    ' {} + | sort > "$scratch/tests"
    comm -23 "$scratch/baseline" "$scratch/tests" > "$scratch/missing"
    if [[ -s "$scratch/missing" ]]; then
        printf 'Missing split tests:\n' >&2
        cat "$scratch/missing" >&2
        exit 1
    fi

    echo "Baseline tests accounted for: $(awk 'END {print NR}' "$scratch/baseline")"

    go tool mtc -check-imports
    GOFLAGS=-mod=mod go mod tidy -diff
    echo "Module files are tidy."

    # Compare checked-in sources, normal generation and a fresh build without generated schema.
    cp -RL "$consumer" "$scratch/before"
    go generate ./...
    local ignored=(-x core-schema)
    if [[ "$consumer" == . ]]; then
        ignored+=(-x zz_catalog.json)
    fi
    diff -r "${ignored[@]}" "$scratch/before" "$consumer"
    mkdir "$scratch/clean"
    for entry in *; do
        if [[ "$entry" != examples ]]; then
            cp -RL "$entry" "$scratch/clean/"
        fi
    done
    (
        cd "$scratch/clean" || exit 1
        if [[ "$consumer" == . ]]; then
            go mod edit -replace="github.com/everything-dies/mechanization-takes-command=$repo"
        fi
        cd "$consumer" || exit 1
        find . -type f -name zz_generated.go -delete
        find store/core-schema -type f -name '*.sql' -delete
        find store/tables store/internal/sqlc -type f \( -name 'zz_*' -o -name '*.sql.go' \) -delete
        go generate .
    )
    diff -r -x go.mod -x .gitignore "$scratch/clean/$consumer" "$consumer"

    go build ./...
    go vet ./...
    go test -race -p 1 -count=1 ./...

    dependencies=$(go list -deps -test ./...)
    if [[ "$dependencies" == *contracts-experiment/checkout* ]]; then
        printf '%s\n' "The module depends on contracts-experiment/checkout." >&2
        exit 1
    fi

    echo "VERIFY PASSED"
}
