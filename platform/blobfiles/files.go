// Package blobfiles adapts scoped platform files to Go Cloud blob buckets.
package blobfiles

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"gocloud.dev/blob"
	_ "gocloud.dev/blob/fileblob"
	_ "gocloud.dev/blob/memblob"
	"gocloud.dev/gcerrors"
)

const checksumKey = "sha256"

// Config selects the URL and tenancy scope for one bucket.
type Config struct {
	URL   string `json:"url"`
	Scope string `json:"scope"`
}

// Files stores objects in the configured Go Cloud buckets.
type Files struct {
	buckets map[string]*blob.Bucket
	scopes  map[string]string
}

// Open constructs the configured buckets and their scopes.
func Open(ctx context.Context, config map[string]Config) (*Files, error) {
	files := &Files{buckets: make(map[string]*blob.Bucket, len(config)), scopes: make(map[string]string, len(config))}
	for name, each := range config {
		if name == "" || (each.Scope != "tenant" && each.Scope != "region") {
			_ = files.Close()
			return nil, fmt.Errorf("bucket %q has an invalid scope", name)
		}
		bucket, err := blob.OpenBucket(ctx, each.URL)
		if err != nil {
			_ = files.Close()
			return nil, fmt.Errorf("open bucket %q: %w", name, err)
		}
		files.buckets[name], files.scopes[name] = bucket, each.Scope
	}
	return files, nil
}

// New wraps already opened buckets and their tenancy scopes.
func New(buckets map[string]*blob.Bucket, scopes map[string]string) *Files {
	return &Files{buckets: buckets, scopes: scopes}
}

// Close closes every configured bucket.
func (files *Files) Close() error {
	var result error
	for _, bucket := range files.buckets {
		result = errors.Join(result, bucket.Close())
	}
	return result
}

// Open reads an object and transparently decompresses names ending in .gz.
func (files *Files) Open(ctx context.Context, bucketName string, name string) (io.ReadCloser, platform.FileInfo, error) {
	bucket, key, err := files.object(ctx, bucketName, name)
	if err != nil {
		return nil, platform.FileInfo{}, err
	}
	readContext, cancel := context.WithCancel(ctx)
	reader, err := bucket.NewReader(readContext, key, nil)
	if err != nil {
		cancel()
		return nil, platform.FileInfo{}, mapError(err)
	}
	attributes, err := bucket.Attributes(ctx, key)
	if err != nil {
		cancel()
		_ = reader.Close()
		return nil, platform.FileInfo{}, mapError(err)
	}
	var raw io.Reader
	reader.As(&raw)
	interrupt, _ := raw.(io.Closer)
	body := &objectReader{
		ctx: readContext, cancel: cancel, interrupt: interrupt,
		source:     objectSource{reader: reader, remaining: reader.Size()},
		compressed: strings.HasSuffix(name, ".gz"),
	}
	return body, fileInfo(name, attributes), nil
}

// Save writes an object atomically, verifies its SHA-256, and supports create-only writes.
func (files *Files) Save(ctx context.Context, bucketName string, name string, body io.Reader, info platform.FileInfo, options platform.SaveOptions) (platform.FileInfo, error) {
	bucket, key, err := files.object(ctx, bucketName, name)
	if err != nil {
		return platform.FileInfo{}, err
	}
	temporary, err := os.CreateTemp("", "service-contracts-blob-*")
	if err != nil {
		return platform.FileInfo{}, platform.ErrUnavailable
	}
	defer func() {
		_ = temporary.Close()
		_ = os.Remove(filepath.Clean(temporary.Name()))
	}()
	hash := sha256.New()
	destination := io.MultiWriter(temporary, hash)
	if strings.HasSuffix(name, ".gz") {
		compressor := gzip.NewWriter(destination)
		if _, err = io.Copy(compressor, body); err == nil {
			err = compressor.Close()
		} else {
			_ = compressor.Close()
		}
	} else {
		_, err = io.Copy(destination, body)
	}
	checksum := hex.EncodeToString(hash.Sum(nil))
	if err != nil || (info.Checksum != "" && !strings.EqualFold(info.Checksum, checksum)) {
		if err != nil {
			return platform.FileInfo{}, mapError(err)
		}
		return platform.FileInfo{}, platform.ErrRejected
	}
	if _, seekError := temporary.Seek(0, io.SeekStart); seekError != nil {
		return platform.FileInfo{}, platform.ErrUnavailable
	}
	writeContext, cancel := context.WithCancel(ctx)
	defer cancel()
	writer, err := bucket.NewWriter(writeContext, key, &blob.WriterOptions{ContentType: info.ContentType,
		Metadata: map[string]string{checksumKey: checksum}, IfNotExist: options.IfAbsent})
	if err != nil {
		return platform.FileInfo{}, mapError(err)
	}
	if _, copyError := io.Copy(writer, temporary); copyError != nil {
		cancel()
		_ = writer.Close()
		return platform.FileInfo{}, mapError(copyError)
	}
	if closeError := writer.Close(); closeError != nil {
		return platform.FileInfo{}, mapError(closeError)
	}
	attributes, err := bucket.Attributes(ctx, key)
	if err != nil {
		return platform.FileInfo{}, mapError(err)
	}
	return platform.FileInfo{Name: name, Size: attributes.Size, ContentType: attributes.ContentType,
		Checksum: checksum, Modified: attributes.ModTime}, nil
}

// Info returns the stored metadata without downloading the object.
func (files *Files) Info(ctx context.Context, bucketName string, name string) (platform.FileInfo, error) {
	bucket, key, err := files.object(ctx, bucketName, name)
	if err != nil {
		return platform.FileInfo{}, err
	}
	attributes, err := bucket.Attributes(ctx, key)
	if err != nil {
		return platform.FileInfo{}, mapError(err)
	}
	return fileInfo(name, attributes), nil
}

func (files *Files) object(ctx context.Context, bucketName string, name string) (*blob.Bucket, string, error) {
	bucket, found := files.buckets[bucketName]
	if !found || bucket == nil {
		return nil, "", platform.ErrNotFound
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\\`) || path.Base(name) != name {
		return nil, "", platform.ErrRejected
	}
	key := name
	if files.scopes[bucketName] == "tenant" {
		tenant, ok := platform.TenantFromContext(ctx)
		if !ok || tenant == "" || tenant == platform.EveryTenant || strings.ContainsAny(tenant, `/\\`) || tenant == "." || tenant == ".." {
			return nil, "", platform.ErrRejected
		}
		key = tenant + "/" + name
	} else if files.scopes[bucketName] != "region" {
		return nil, "", platform.ErrRejected
	}
	return bucket, key, nil
}

func fileInfo(name string, attributes *blob.Attributes) platform.FileInfo {
	return platform.FileInfo{Name: name, Size: attributes.Size, ContentType: attributes.ContentType,
		Checksum: attributes.Metadata[checksumKey], Modified: attributes.ModTime}
}

func mapError(err error) error {
	if gcerrors.Code(err) == gcerrors.NotFound {
		return platform.ErrNotFound
	}
	if gcerrors.Code(err) == gcerrors.AlreadyExists || gcerrors.Code(err) == gcerrors.FailedPrecondition {
		return platform.ErrConflict
	}
	return fmt.Errorf("%w: object storage", platform.ErrUnavailable)
}

type objectSource struct {
	reader    *blob.Reader
	remaining int64
	failure   error
}

func (source *objectSource) Read(buffer []byte) (int, error) {
	n, err := source.reader.Read(buffer)
	source.remaining -= int64(n)
	if errors.Is(err, io.EOF) {
		if source.remaining <= 0 {
			return n, io.EOF
		}
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		source.failure = err
	}
	return n, err
}

type objectReader struct {
	mu         sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	interrupt  io.Closer
	source     objectSource
	compressed bool
	gzip       *gzip.Reader
}

func (reader *objectReader) Read(buffer []byte) (int, error) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	if !reader.compressed {
		return reader.source.Read(buffer)
	}
	if reader.gzip == nil {
		gzipReader, err := gzip.NewReader(&reader.source)
		if err != nil {
			return 0, reader.gzipError(err, true)
		}
		reader.gzip = gzipReader
	}
	n, err := reader.gzip.Read(buffer)
	return n, reader.gzipError(err, false)
}

func (reader *objectReader) gzipError(err error, header bool) error {
	if reader.source.failure != nil {
		return reader.source.failure
	}
	if errors.Is(err, gzip.ErrHeader) || errors.Is(err, gzip.ErrChecksum) ||
		errors.Is(err, io.ErrUnexpectedEOF) || (header && errors.Is(err, io.EOF)) {
		return platform.FieldError{Field: "file", Message: "is not valid gzip"}
	}
	return err
}

func (reader *objectReader) Close() error {
	reader.cancel()
	if !reader.mu.TryLock() {
		// The driver stream can be closed while Go Cloud is still updating its read state.
		if reader.interrupt != nil {
			_ = reader.interrupt.Close()
		}
		reader.mu.Lock()
	}
	defer reader.mu.Unlock()
	if reader.gzip != nil {
		_ = reader.gzip.Close()
	}
	err := reader.source.reader.Close()
	if errors.Is(err, os.ErrClosed) {
		return nil
	}
	return err
}

var _ platform.Files = (*Files)(nil)
