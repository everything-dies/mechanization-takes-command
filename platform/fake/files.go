package fake

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

type fileKey struct{ bucket, name string }

type fileObject struct {
	data []byte
	info platform.FileInfo
}

// Files stores scoped objects in memory.
type Files struct {
	mu      sync.RWMutex
	scopes  map[string]string
	objects map[fileKey]fileObject
	secret  []byte
}

// NewFiles creates tenant-scoped memory buckets with offline download links.
func NewFiles(names ...string) *Files { return newFiles("tenant", names...) }

// NewRegionalFiles creates region-scoped memory buckets.
func NewRegionalFiles(names ...string) *Files { return newFiles("region", names...) }

func newFiles(scope string, names ...string) *Files {
	f := &Files{scopes: make(map[string]string), objects: make(map[fileKey]fileObject), secret: []byte(rand.Text())}
	for _, name := range names {
		f.scopes[name] = scope
	}
	return f
}

func (f *Files) object(ctx context.Context, bucket, name string) (fileKey, error) {
	if err := ctx.Err(); err != nil {
		return fileKey{}, err
	}
	scope, ok := f.scopes[bucket]
	if !ok {
		return fileKey{}, platform.ErrNotFound
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\\`) || path.Base(name) != name {
		return fileKey{}, platform.ErrRejected
	}
	if scope == "tenant" {
		tenant, ok := platform.TenantFromContext(ctx)
		if !ok || tenant == "" || tenant == platform.EveryTenant || tenant == platform.RegionalTenant || tenant == "." || tenant == ".." || strings.ContainsAny(tenant, `/\\`) {
			return fileKey{}, platform.ErrRejected
		}
		name = tenant + "/" + name
	}
	return fileKey{bucket, name}, nil
}

// Close releases the in-memory file store.
func (*Files) Close() error { return nil }

// TenantBucket reports whether a bucket is tenant scoped.
func (f *Files) TenantBucket(name string) bool { return f.scopes[name] == "tenant" }

// Save atomically saves bytes and validates the stored checksum.
func (f *Files) Save(ctx context.Context, bucket, name string, body io.Reader, info platform.FileInfo, options platform.SaveOptions) (platform.FileInfo, error) {
	key, err := f.object(ctx, bucket, name)
	if err != nil {
		return platform.FileInfo{}, err
	}
	var buf bytes.Buffer
	if strings.HasSuffix(name, ".gz") {
		writer := gzip.NewWriter(&buf)
		_, err = io.Copy(writer, body)
		closeErr := writer.Close()
		if err == nil {
			err = closeErr
		}
	} else {
		_, err = io.Copy(&buf, body)
	}
	if err != nil {
		return platform.FileInfo{}, fmt.Errorf("%w: object storage", platform.ErrUnavailable)
	}
	if err = ctx.Err(); err != nil {
		return platform.FileInfo{}, err
	}
	sum := sha256.Sum256(buf.Bytes())
	checksum := hex.EncodeToString(sum[:])
	if info.Checksum != "" && !strings.EqualFold(info.Checksum, checksum) {
		return platform.FileInfo{}, platform.ErrRejected
	}
	info = platform.FileInfo{Name: name, Size: int64(buf.Len()), ContentType: info.ContentType, Checksum: checksum, Modified: time.Now()}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.objects[key]; exists && options.IfAbsent {
		return platform.FileInfo{}, platform.ErrConflict
	}
	f.objects[key] = fileObject{data: buf.Bytes(), info: info}
	return info, nil
}

// Info returns metadata for a stored object.
func (f *Files) Info(ctx context.Context, bucket, name string) (platform.FileInfo, error) {
	key, err := f.object(ctx, bucket, name)
	if err != nil {
		return platform.FileInfo{}, err
	}
	f.mu.RLock()
	obj, ok := f.objects[key]
	f.mu.RUnlock()
	if !ok {
		return platform.FileInfo{}, platform.ErrNotFound
	}
	return obj.info, nil
}

type fileReader struct {
	ctx context.Context
	io.ReadCloser
}

func (r fileReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReadCloser.Read(b)
}

// Open returns a reader for an object, decompressing gzip objects.
func (f *Files) Open(ctx context.Context, bucket, name string) (io.ReadCloser, platform.FileInfo, error) {
	key, err := f.object(ctx, bucket, name)
	if err != nil {
		return nil, platform.FileInfo{}, err
	}
	f.mu.RLock()
	obj, ok := f.objects[key]
	f.mu.RUnlock()
	if !ok {
		return nil, platform.FileInfo{}, platform.ErrNotFound
	}
	reader := io.NopCloser(bytes.NewReader(obj.data))
	if strings.HasSuffix(name, ".gz") {
		reader, err = gzip.NewReader(reader)
		if err != nil {
			return nil, platform.FileInfo{}, platform.FieldError{Field: "file", Message: "is not valid gzip"}
		}
	}
	return fileReader{ctx, reader}, obj.info, nil
}

// Delete removes a scoped object.
func (f *Files) Delete(ctx context.Context, bucket, name string) error {
	key, err := f.object(ctx, bucket, name)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.objects[key]; !ok {
		return platform.ErrNotFound
	}
	delete(f.objects, key)
	return nil
}

// SignedURL creates an offline HMAC-signed GET URL.
func (f *Files) SignedURL(ctx context.Context, bucket, name string, ttl time.Duration) (string, error) {
	if ttl <= 0 || ttl > platform.MaxSignedURLTTL {
		return "", platform.ErrRejected
	}
	key, err := f.object(ctx, bucket, name)
	if err != nil {
		return "", err
	}
	if !f.TenantBucket(bucket) {
		return "", platform.ErrRejected
	}
	expiry := time.Now().Add(ttl).Unix()
	mac := hmac.New(sha256.New, f.secret)
	_, _ = fmt.Fprintf(mac, "GET\n%s/%s\n%d", key.bucket, key.name, expiry)
	u := url.URL{Scheme: "https", Host: "files.invalid", Path: "/" + key.bucket + "/" + key.name}
	q := u.Query()
	q.Set("obj", key.name)
	q.Set("expires", strconv.FormatInt(expiry, 10))
	q.Set("signature", hex.EncodeToString(mac.Sum(nil)))
	u.RawQuery = q.Encode()
	return u.String(), nil
}
