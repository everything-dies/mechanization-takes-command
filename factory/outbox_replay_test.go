package factory

import (
	"errors"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type unusedReplayTx struct {
	platform.Tx
	platform.ReplayTx
}

func TestReplayEnforcesBatchLimitBeforeStoreAccess(test *testing.T) {
	tx := &traced{tenant: "lisbon", raw: unusedReplayTx{}}
	env := Env{Tx: tx, Caller: platform.Identity{Tenant: "lisbon"}, replay: &replayScope{
		ReplaySettings: ReplaySettings{Sink: "loyalty-rules", MaxItems: 1, Attempts: 8},
		change:         Change{Detail: map[string]any{"reason": "recipient requested a resend"}},
	}}
	if err := env.Replay([]string{"first", "second"}); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("oversized replay = %v, want refusal before accessing the outbox", err)
	}
	if !errors.Is(tx.firstStageError, platform.ErrRejected) {
		test.Fatalf("commit error = %v, want rollback even if Process ignores the refusal", tx.firstStageError)
	}
}
