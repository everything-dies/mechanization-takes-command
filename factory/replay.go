package factory

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// ReplaySettings binds a tracked process to one sink and its replay limits.
type ReplaySettings struct {
	Sink     string
	MaxItems int
	Attempts int
	MaxAge   time.Duration
}

type replayScope struct {
	ReplaySettings
	audit   AuditSettings
	feature string
	change  Change
	seen    map[string]bool
}

// Replay stages a new delivery and job for each original in the caller's city and declared sink.
func (env Env) Replay(deliveryIDs []string) (err error) {
	tx, ok := env.Tx.(*traced)
	if !ok {
		return platform.ErrRejected
	}
	defer func() {
		tx.publishMutex.Lock()
		defer tx.publishMutex.Unlock()
		if tx.firstStageError == nil {
			tx.firstStageError = err
		}
	}()
	scope := env.replay
	if scope == nil || !validTenant(tx.tenant) || env.Caller.Tenant != tx.tenant {
		return platform.ErrRejected
	}
	reason, _ := scope.change.Detail["reason"].(string)
	if strings.TrimSpace(reason) == "" || len(deliveryIDs) == 0 || len(deliveryIDs) > scope.MaxItems-len(scope.seen) {
		return platform.ErrRejected
	}
	outbox, ok := tx.raw.(platform.ReplayTx)
	if !ok {
		return fmt.Errorf("%w: replay requires a transactional outbox", platform.ErrRejected)
	}
	if scope.seen == nil {
		scope.seen = make(map[string]bool, len(deliveryIDs))
	}
	ids := slices.Clone(deliveryIDs)
	slices.Sort(ids)
	for _, id := range ids {
		if strings.TrimSpace(id) == "" || scope.seen[id] {
			return platform.ErrRejected
		}
		scope.seen[id] = true
	}
	for _, id := range ids {
		var delivery platform.Delivery
		var lockError error
		if scope.MaxAge > 0 {
			bounded, ok := tx.raw.(interface {
				LockReplaySince(context.Context, string, string, string, time.Time) (platform.Delivery, error)
			})
			if !ok || env.Clock == nil {
				return platform.ErrRejected
			}
			delivery, lockError = bounded.LockReplaySince(tx.ctx, id, scope.Sink, tx.runtime.Deps.Region, env.Clock.Now().Add(-scope.MaxAge))
		} else {
			delivery, lockError = outbox.LockReplay(tx.ctx, id, scope.Sink, tx.runtime.Deps.Region)
		}
		if errors.Is(lockError, platform.ErrNotFound) {
			return platform.ErrRejected
		}
		if lockError != nil {
			return lockError
		}
		delivery.ID = NewID()
		if err := outbox.InsertDelivery(tx.ctx, delivery, scope.Attempts); err != nil {
			return err
		}
		tx.wroteBusiness.Store(true)
		change := Change{Subject: id, Detail: maps.Clone(scope.change.Detail)}
		change.Detail["replayNumber"] = delivery.Replay
		if err := scope.audit.Record(env, scope.feature, change); err != nil {
			return err
		}
	}
	return nil
}
