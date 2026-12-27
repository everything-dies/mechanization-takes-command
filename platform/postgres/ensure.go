package postgres

import (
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
	return store.withDocumentLock(ctx, query, intent.Region, "ensure_intents", intent.DefinitionHash, work)
}

func (store *Store) SaveEnsureIntent(ctx context.Context, intent platform.EnsureIntent) error {
	return store.Transaction(ctx, platform.TxOptions{Tenant: platform.RegionalTenant}, func(tx platform.Tx) error {
		_, err := tx.(*transaction).native.Exec(ctx, `INSERT INTO public.ensure_intents
			(region, feature, definition_hash, action, desired) VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (region, feature, definition_hash) DO NOTHING`,
			intent.Region, intent.Feature, intent.DefinitionHash, intent.Action, intent.Desired)
		return err
	})
}

func (store *Store) OpenEnsureIntents(ctx context.Context, region string) ([]platform.EnsureIntent, error) {
	var intents []platform.EnsureIntent
	err := store.Transaction(ctx, platform.TxOptions{Tenant: platform.RegionalTenant, ReadOnly: true}, func(tx platform.Tx) error {
		rows, err := tx.(*transaction).native.Query(ctx, `SELECT feature, definition_hash, action, desired
			FROM public.ensure_intents WHERE region = $1 AND state = 'open' ORDER BY feature, definition_hash`, region)
		if err != nil {
			return err
		}
		intents, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (platform.EnsureIntent, error) {
			intent := platform.EnsureIntent{Region: region}
			scanError := row.Scan(&intent.Feature, &intent.DefinitionHash, &intent.Action, &intent.Desired)
			return intent, scanError
		})
		return err
	})
	return intents, err
}

func (store *Store) DeleteEnsureIntent(ctx context.Context, intent platform.EnsureIntent) error {
	return store.Transaction(ctx, platform.TxOptions{Tenant: platform.RegionalTenant}, func(tx platform.Tx) error {
		_, err := tx.(*transaction).native.Exec(ctx, `DELETE FROM public.ensure_intents
			WHERE region = $1 AND feature = $2 AND definition_hash = $3 AND state = 'open'`,
			intent.Region, intent.Feature, intent.DefinitionHash)
		return err
	})
}

func (store *Store) CloseEnsureIntent(ctx context.Context, tx platform.Tx, intent platform.EnsureIntent, outcome string) (string, error) {
	backend, ok := tx.(*transaction)
	if !ok || backend.tenant != platform.RegionalTenant {
		return "", errors.New("ensure intent closure requires a regional PostgreSQL transaction")
	}
	var action string
	err := backend.native.QueryRow(ctx, `UPDATE public.ensure_intents SET state = 'closed', outcome = $4, closed_at = clock_timestamp()
		WHERE region = $1 AND feature = $2 AND definition_hash = $3 AND state = 'open' RETURNING action`,
		intent.Region, intent.Feature, intent.DefinitionHash, outcome).Scan(&action)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return action, mapError(err)
}
