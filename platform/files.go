package platform

import (
	"context"
	"io"
	"time"
)

// MaxSignedURLTTL bounds how long a download link can grant access.
const MaxSignedURLTTL = time.Hour

// ReadFiles grants read access to scoped objects.
type ReadFiles interface {
	// Open returns a reader whose reads can be cancelled by ctx.
	Open(ctx context.Context, bucket string, name string) (io.ReadCloser, FileInfo, error)
	Info(ctx context.Context, bucket string, name string) (FileInfo, error)
	// SignedURL grants GET access for a positive duration up to MaxSignedURLTTL.
	SignedURL(ctx context.Context, bucket, name string, ttl time.Duration) (string, error)
}

// Files opens, saves and inspects objects in configured buckets.
type Files interface {
	ReadFiles
	// Save atomically writes an object and returns the SHA-256 of the bytes it stored.
	// When info.Checksum is supplied, Save verifies it before making the object visible.
	Save(ctx context.Context, bucket string, name string, body io.Reader, info FileInfo, options SaveOptions) (FileInfo, error)
}

// FileInfo describes an object and the checksum of its stored bytes.
type FileInfo struct {
	Name        string
	Size        int64
	ContentType string
	Checksum    string // SHA-256 in hexadecimal
	Modified    time.Time
}

// SaveOptions controls whether an object can replace an existing object.
type SaveOptions struct {
	IfAbsent bool
}
