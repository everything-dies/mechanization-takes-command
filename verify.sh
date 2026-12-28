#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source tools/verify-module.sh

go list -deps -test ./... > "$scratch/dependencies"
if grep -E '^(example.com/parking|github.com/everything-dies/mechanization-takes-command/(examples|features|services|flags|store/(tables|migrations|internal)|app|service|lib|integration|cmd/host))(/|$)' "$scratch/dependencies"; then
    echo "Core depends on an example." >&2
    exit 1
fi
echo "Core packages and tests are independent of examples."

grep -v '^examples/' tools/split-test-ledger.txt > "$scratch/baseline"
verify_module internal/testconsumer
