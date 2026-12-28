package fake

import (
	"github.com/everything-dies/mechanization-takes-command/platform/blobfiles"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
)

// NewFiles creates tenant-scoped memory buckets with offline download links.
func NewFiles(names ...string) *blobfiles.Files {
	buckets := make(map[string]*blob.Bucket, len(names))
	scopes := make(map[string]string, len(names))
	for _, name := range names {
		buckets[name] = memblob.OpenBucket(nil)
		scopes[name] = "tenant"
	}
	return blobfiles.New(buckets, scopes)
}
