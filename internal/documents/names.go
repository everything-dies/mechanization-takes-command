// Package documents names the document tables owned by the runtime.
package documents

import "strings"

const (
	// Idempotency stores completed HTTP answers.
	Idempotency = Prefix + "idempotency"
	// Fanout stores the result committed with each city's tracked work.
	Fanout = Prefix + "fanout"
	// Handled stores processed message identities.
	Handled = Prefix + "handled"
	// Sagas stores saga progress.
	Sagas = Prefix + "sagas"
	// Schedule stores schedule state.
	Schedule = Prefix + "schedule"
	// Prefix reserves document names owned by the runtime.
	Prefix = "runtime/"
)

// Reserved reports whether a name belongs to the runtime.
func Reserved(name string) bool {
	return strings.HasPrefix(name, Prefix)
}
