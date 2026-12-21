package postgres

import (
	"encoding/json"
	"errors"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/jackc/pgx/v5"
)

// Get decodes a document and returns its version.
func (transaction *transaction) Get(table string, key string, value any) (int64, error) {
	type document struct {
		Version int64
		Body    json.RawMessage
	}
	rows, err := transaction.native.Query(transaction.ctx,
		"SELECT version, doc FROM public.documents WHERE name = $1 AND key = $2 LIMIT 2", table, key)
	if err != nil {
		return 0, mapError(err)
	}
	found, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[document])
	if errors.Is(err, pgx.ErrTooManyRows) {
		return 0, platform.ErrConflict
	}
	if err != nil {
		return 0, mapError(err)
	}
	return found.Version, json.Unmarshal(found.Body, value)
}

// Put creates, updates or upserts a document according to its expected version.
func (transaction *transaction) Put(table string, key string, value any, expected int64) (int64, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return 0, err
	}
	const insert = "INSERT INTO public.documents (name, key, doc) VALUES ($1, $2, $3)"
	var row pgx.Row
	switch expected {
	case platform.Absent:
		row = transaction.native.QueryRow(transaction.ctx, insert+
			" ON CONFLICT (tenant, name, key) DO NOTHING RETURNING version", table, key, body)
	case platform.Any:
		row = transaction.native.QueryRow(transaction.ctx, insert+
			" ON CONFLICT (tenant, name, key) DO UPDATE SET doc = EXCLUDED.doc, version = documents.version + 1 RETURNING version",
			table, key, body)
	default:
		row = transaction.native.QueryRow(transaction.ctx,
			"UPDATE public.documents SET doc = $3, version = version + 1 WHERE name = $1 AND key = $2 AND version = $4 RETURNING version",
			table, key, body, expected)
	}
	var version int64
	err = row.Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, platform.ErrConflict
	}
	return version, mapError(err)
}

// Delete removes a document if it exists.
func (transaction *transaction) Delete(table string, key string) error {
	_, err := transaction.DeleteDocumentRows(table, key)
	return err
}

// DeleteDocumentRows removes a document and returns the number of affected rows.
func (transaction *transaction) DeleteDocumentRows(table string, key string) (int64, error) {
	tag, err := transaction.native.Exec(transaction.ctx, "DELETE FROM public.documents WHERE name = $1 AND key = $2", table, key)
	return tag.RowsAffected(), mapError(err)
}

// Lock holds a tenant's document key until this transaction ends.
func (transaction *transaction) Lock(table string, key string) error {
	_, err := transaction.native.Exec(transaction.ctx, "SELECT pg_advisory_xact_lock("+documentLockKey+")", transaction.tenant, table, key)
	return mapError(err)
}

// Scan visits the scoped documents whose keys begin with prefix.
func (transaction *transaction) Scan(table string, prefix string, each func(string, json.RawMessage) bool) error {
	return transaction.ScanDocuments(table, prefix, func(_ string, key string, body json.RawMessage) bool {
		return each(key, body)
	})
}

// ScanDocuments visits scoped documents with their tenant from the database row.
func (transaction *transaction) ScanDocuments(table string, prefix string, each func(tenant, key string, body json.RawMessage) bool) error {
	type document struct {
		Tenant string
		Key    string
		Body   json.RawMessage
	}
	rows, err := transaction.native.Query(transaction.ctx, `
		SELECT tenant, key, doc FROM public.documents WHERE name = $1 AND starts_with(key, $2)
		ORDER BY key COLLATE "C", tenant COLLATE "C"`, table, prefix)
	if err != nil {
		return mapError(err)
	}
	// Close the result before calling work that may issue another statement on this transaction.
	documents, err := pgx.CollectRows(rows, pgx.RowToStructByPos[document])
	if err != nil {
		return mapError(err)
	}
	for _, document := range documents {
		if !each(document.Tenant, document.Key, document.Body) {
			break
		}
	}
	return nil
}

// Publish stages a message for the transaction's tenant.
func (transaction *transaction) Publish(topic string, message platform.Message) error {
	_, err := transaction.native.Exec(transaction.ctx, `
		INSERT INTO public.outbox_messages (id, topic, body, trace_id, attempt, region, body_bytes)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		message.ID, topic, message.Body, message.TraceID, message.Attempt, message.Region, []byte(message.Body))
	return mapError(err)
}
