package postgres

import (
	"cmp"
	"context"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

var _ platform.EnsureIntentStore = (*Store)(nil)

func (store *Store) WithEnsureIntent(ctx context.Context, intent platform.EnsureIntent, reconcile bool, work func(context.Context) error) error {
	query := "SELECT true FROM pg_advisory_lock_shared(" + documentLockKey + ")"
	if reconcile {
		query = "SELECT pg_try_advisory_lock(" + documentLockKey + ")"
	}
	return store.withDocumentLock(ctx, query, intent.Region, "ensure_intents", intent.DefinitionHash+intent.Tenant, work)
}

func (store *Store) SaveEnsureIntent(ctx context.Context, intent platform.EnsureIntent) error {
	return store.Transaction(ctx, platform.TxOptions{Tenant: cmp.Or(intent.Tenant, platform.RegionalTenant)}, func(tx platform.Tx) error {
		_, err := tx.(*transaction).native.Exec(ctx, `INSERT INTO public.ensure_intents AS i
			(region, tenant, feature, definition_hash, action, desired) VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (region, tenant, feature, definition_hash) DO UPDATE
			SET state = 'open', outcome = NULL, closed_at = NULL,
			    action = CASE WHEN i.state = 'open' THEN i.action ELSE EXCLUDED.action END,
			    pending_writes = CASE WHEN i.state = 'open' THEN i.pending_writes + 1 ELSE 1 END
			WHERE i.state = 'open' OR i.outcome IN ('refused', 'unconfirmed')`,
			intent.Region, intent.Tenant, intent.Feature, intent.DefinitionHash, intent.Action, intent.Desired)
		return err
	})
}

func (store *Store) OpenEnsureIntents(ctx context.Context, region string) ([]platform.EnsureIntent, error) {
	var intents []platform.EnsureIntent
	err := store.Transaction(ctx, platform.TxOptions{Tenant: platform.EveryTenant, ReadOnly: true}, func(tx platform.Tx) error {
		rows, err := tx.(*transaction).native.Query(ctx, `SELECT tenant, feature, definition_hash, action, desired
			FROM public.ensure_intents WHERE region = $1 AND state = 'open' ORDER BY tenant, feature, definition_hash`, region)
		if err != nil {
			return err
		}
		intents, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (platform.EnsureIntent, error) {
			intent := platform.EnsureIntent{Region: region}
			scanError := row.Scan(&intent.Tenant, &intent.Feature, &intent.DefinitionHash, &intent.Action, &intent.Desired)
			return intent, scanError
		})
		return err
	})
	return intents, err
}

func (store *Store) DeleteEnsureIntent(ctx context.Context, intent platform.EnsureIntent) error {
	return store.Transaction(ctx, platform.TxOptions{Tenant: cmp.Or(intent.Tenant, platform.RegionalTenant)}, func(tx platform.Tx) error {
		_, err := tx.(*transaction).native.Exec(ctx, `DELETE FROM public.ensure_intents
			WHERE region = $1 AND tenant = $2 AND feature = $3 AND definition_hash = $4 AND state = 'open'`,
			intent.Region, intent.Tenant, intent.Feature, intent.DefinitionHash)
		return err
	})
}

func (store *Store) CloseEnsureIntent(ctx context.Context, tx platform.Tx, intent platform.EnsureIntent, outcome string) (string, error) {
	backend, ok := tx.(*transaction)
	if !ok || backend.tenant != cmp.Or(intent.Tenant, platform.RegionalTenant) {
		return "", errors.New("ensure intent closure requires a matching PostgreSQL tenant transaction")
	}
	// A refusal resolves only its own write. A crashed writer still needs recovery.
	if outcome == "refused" {
		var pending int
		err := backend.native.QueryRow(ctx, `UPDATE public.ensure_intents SET pending_writes = pending_writes - 1
			WHERE region = $1 AND tenant = $2 AND feature = $3 AND definition_hash = $4 AND state = 'open'
			RETURNING pending_writes`, intent.Region, intent.Tenant, intent.Feature, intent.DefinitionHash).Scan(&pending)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		}
		if err != nil || pending > 0 {
			return "", mapError(err)
		}
	}
	var action string
	err := backend.native.QueryRow(ctx, `UPDATE public.ensure_intents
		SET state = 'closed', outcome = $5, closed_at = clock_timestamp(), pending_writes = 0
		WHERE region = $1 AND tenant = $2 AND feature = $3 AND definition_hash = $4 AND state = 'open' RETURNING action`,
		intent.Region, intent.Tenant, intent.Feature, intent.DefinitionHash, outcome).Scan(&action)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return action, mapError(err)
}
