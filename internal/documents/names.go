// Package documents names the document tables owned by the runtime.
package documents

const (
	// Idempotency stores completed HTTP answers.
	Idempotency = "idempotency"
	// Handled stores processed message identities.
	Handled = "handled"
	// Sagas stores saga progress.
	Sagas = "sagas"
)

// Reserved reports whether a name belongs to the runtime.
func Reserved(name string) bool {
	switch name {
	case Idempotency, Handled, Sagas:
		return true
	default:
		return false
	}
}
