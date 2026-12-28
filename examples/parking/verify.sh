#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ../../tools/verify-module.sh

sed -n 's|^examples/parking/||p' ../../tools/split-test-ledger.txt > "$scratch/baseline"
# Three replacement cases exercise the core service handles in factory.
cut -d ' ' -f 2 ../../tools/split-test-ledger.txt | sort -u > "$scratch/module"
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

verify_module .
