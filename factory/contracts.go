package factory

import "time"

// Tick identifies one scheduled invocation and its effective time window.
type Tick struct {
	Region      string
	Tenant      string
	ScheduledAt time.Time
	StartedAt   time.Time
	Key         string
	Cutoff      time.Time
}

// PageRequest asks for a bounded page after an opaque cursor.
type PageRequest struct {
	Cursor string
	Limit  int
}

// Page holds a page of observations and its continuation cursor.
type Page[T any] struct {
	Items []T
	Next  string
}

// File is a bounded upload handed to Parse.
type File struct {
	Name        string
	ContentType string
	Size        int64
	Data        []byte
}

// Download holds the bounded file response returned by Format.
type Download struct {
	Filename    string
	ContentType string
	Data        []byte
}

// Change describes the subject and details of an audited write.
type Change struct {
	Subject string
	Detail  map[string]any
}

// BoolFlag is the name of a generated boolean flag.
type BoolFlag string

// TextFlag is the name of a generated text flag.
type TextFlag string

// NumberFlag is the name of a generated integer flag.
type NumberFlag string

// Flags reads values from the flag dataset revision selected for one unit of work.
type Flags interface {
	On(flag BoolFlag) bool
	Text(flag TextFlag) string
	Number(flag NumberFlag) int64
}

// PollStatus indicates whether the outside work is pending, complete or failed.
type PollStatus string

const (
	// PollPending leaves the flow running for another poll.
	PollPending PollStatus = "pending"
	// PollDone completes the outside work with its result.
	PollDone PollStatus = "done"
	// PollFailed records a terminal failure.
	PollFailed PollStatus = "failed"
)

// PollOutcome reports the outcome of polling one flow run.
type PollOutcome[R any] struct {
	Status PollStatus
	Result R
	Reason string
}
