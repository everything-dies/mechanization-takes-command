#!/usr/bin/env bash
set -euo pipefail

# Reproducible falsifiable verification of mtc's architectural, crash-boundary,
# isolation, and performance claims against live PostgreSQL 17 / PostGIS 3.5.
cd "$(dirname "$0")/.."
export GOWORK=off GOTOOLCHAIN=local

run_claim() {
    local label=$1 dir=$2 pkg=$3 pattern=$4
    printf "  [RUN]  %s\n" "$label"
    (cd "$dir" && go test -race -count=1 -p 1 -run "$pattern" "$pkg" >/dev/null)
    printf "  [PASS] %s\n" "$label"
}

echo "=== mtc Falsifiable Claims Verifier ==="
echo "1. Structural & compile-time guardrails"
run_claim "Import/clock/client AST gates & schema checks" "." "./cmd/mtc" '^(TestTableGeneratorRejects|TestSerializableDeclarationChecksRetrySafety|TestOutboxDeclarations|TestTenantDeclarationsAndWiring)'
run_claim "Only runtime & saga bookkeeping open store txs" "." "./factory" '^TestOnlyRuntimeAndSagaBookkeepingOpenStoreTransactions$'

echo "2. Forced RLS & spatial scan bounds (PostgreSQL 17 / PostGIS 3.5)"
run_claim "PostGIS spatial filters under forced RLS (D-54)" "." "./store" '^TestShapeFiltersUseBoundedSequentialScanUnderRLS$'
run_claim "100k-200k MERGE Replace atomicity & concurrency" "." "./store" '^TestReplace(ConcurrentCoverageLeavesOneCompleteSet|ReaderSeesOnlyCommittedCoverage|RejectionsAndRollbackPreserveCoverage)$'

echo "3. Crash boundaries, OS subprocess kills & recovery"
run_claim "Saga crash at every step & mid-undo recovery" "." "./factory" '^Test(ACrashAtEachPointIsFinishedByRecoverWithoutASecondEffect|ACrashDuringTheUndosIsFinishedByRecoverWithEachUndoOnce|RecoverUndoesARunThatCrashedInFinishAfterItsDeadline)$'
run_claim "Tracked process OS subprocess kill-9 recovery" "examples/parking" "./integration" '^Test(TrackedCrashAfterPrepare|ProcessCrashBoundaries)$'
run_claim "Outbox relay crash after remote HTTP 200 acceptance" "examples/parking" "./integration" '^Test(RelayCrashAfterOutsideAcceptance|RelayRescuedJobRejectsOldFailure)$'
run_claim "Flow worker kill-9, event relay & row-guard race" "examples/parking" "./integration" '^Test(FlowDispatchSurvivesCrash|FlowEventKillBeforeRelay|FlowGuardRaceIsolationAndReplace)$'

echo "4. Dispatch & cache hot-path benchmarks (zero-DB)"
go test -run=^$ -bench='^Benchmark(RawNetHTTPJSON|StepsDispatchNoDB|StepsCachedHit)$' -benchmem -count=3 -benchtime=500ms ./factory

echo "=== ALL CLAIMS VERIFIED ==="
