package platform

import (
	"context"
	"encoding/json"
)

// EnsureIntent is the durable description of an outside definition.
type EnsureIntent struct {
	Region, Feature, DefinitionHash, Action string
	Desired                                 json.RawMessage
}

// EnsureIntentStore persists regional startup writes and coordinates their recovery.
type EnsureIntentStore interface {
	// WithEnsureIntent allows concurrent writers and defers recovery while a writer holds the intent.
	WithEnsureIntent(ctx context.Context, intent EnsureIntent, reconcile bool, work func(context.Context) error) error
	SaveEnsureIntent(context.Context, EnsureIntent) error
	OpenEnsureIntents(ctx context.Context, region string) ([]EnsureIntent, error)
	DeleteEnsureIntent(context.Context, EnsureIntent) error
	// CloseEnsureIntent returns the saved action if this transaction closed the intent.
	CloseEnsureIntent(ctx context.Context, tx Tx, intent EnsureIntent, outcome string) (string, error)
}
