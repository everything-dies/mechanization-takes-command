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

// Request describes a bounded JSON, multipart or raw request body.
type Request struct {
	Bucket    string
	Format    string
	FileField string
	MaxBytes  int64
	Accept    []string
}

// Response describes a JSON or bounded file response.
type Response struct {
	Format   string
	MaxBytes int64
}

// Change describes the subject and details of an audited write.
type Change struct {
	Subject string         `json:"subject"`
	Detail  map[string]any `json:"detail,omitempty"`
}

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
