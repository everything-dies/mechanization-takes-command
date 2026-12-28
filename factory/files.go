package factory

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

// FilePolicy grants one feature a mode and maximum size for a bucket.
type FilePolicy struct {
	Mode  string
	Limit int64
}

// FileImport specifies the object and bounds for a regional file consumer.
type FileImport[E any] struct {
	Bucket   string
	Name     func(E) string
	MaxBytes int64
	MaxRows  int
	Policies map[string]FilePolicy
}

func (file *FileImport[E]) read(ctx context.Context, files Files, name string) ([][]string, error) {
	reader, _, err := files.Open(ctx, file.Bucket, name)
	if err != nil {
		return nil, err
	}
	closeReader := sync.OnceValue(reader.Close)
	stop := context.AfterFunc(ctx, func() { _ = closeReader() })
	defer stop()
	rows, decodeError := decodeCSV(reader, file.MaxBytes, file.MaxRows)
	closeError := closeReader()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rows, errors.Join(decodeError, closeError)
}

// Expose only the read methods, even through a type assertion.
type readFiles struct{ platform.ReadFiles }

func requestFiles(storage platform.Files, tenant string, buckets []string) platform.ReadFiles {
	policies := make(map[string]FilePolicy, len(buckets))
	scoped, ok := storage.(interface{ TenantBucket(string) bool })
	for _, bucket := range buckets {
		if ok && !scoped.TenantBucket(bucket) {
			continue
		}
		policies[bucket] = FilePolicy{Mode: "read", Limit: math.MaxInt64}
	}
	return readFiles{NewFiles(storage, tenant, policies)}
}

// Files is a feature-scoped file handle for use outside a transaction.
type Files struct {
	storage platform.Files
	tenant  string
	policy  map[string]FilePolicy
}

// NewFiles creates a capability limited to declared buckets, modes and sizes.
func NewFiles(storage platform.Files, tenant string, policy map[string]FilePolicy) Files {
	if storage != nil {
		storage = measuredFiles{storage}
	}
	return Files{storage: storage, tenant: tenant, policy: policy}
}

// Open opens a bounded object from a declared read bucket.
func (files Files) Open(ctx context.Context, bucket string, name string) (io.ReadCloser, platform.FileInfo, error) {
	setting, err := files.allowed(bucket, "read")
	if err != nil {
		return nil, platform.FileInfo{}, err
	}
	reader, info, err := files.storage.Open(platform.WithFileTenant(ctx, files.tenant), bucket, name)
	if err != nil {
		return nil, platform.FileInfo{}, err
	}
	if !strings.HasSuffix(name, ".gz") && info.Size > setting.Limit {
		_ = reader.Close()
		return nil, platform.FileInfo{}, Status{Code: 413, Message: "the file exceeds its size limit"}
	}
	return &boundedFile{ReadCloser: reader, limit: setting.Limit}, info, nil
}

// Save writes a bounded object to a declared write bucket.
func (files Files) Save(ctx context.Context, bucket string, name string, body io.Reader, info platform.FileInfo, options platform.SaveOptions) (platform.FileInfo, error) {
	setting, err := files.allowed(bucket, "write")
	if err != nil {
		return platform.FileInfo{}, err
	}
	reader := &boundedInput{reader: body, limit: setting.Limit}
	result, err := files.storage.Save(platform.WithFileTenant(ctx, files.tenant), bucket, name, reader, info, options)
	if reader.exceeded {
		return platform.FileInfo{}, Status{Code: 413, Message: "the file exceeds its size limit"}
	}
	if err != nil {
		return platform.FileInfo{}, err
	}
	return result, nil
}

// Info returns metadata for a bounded object in a declared read bucket.
func (files Files) Info(ctx context.Context, bucket string, name string) (platform.FileInfo, error) {
	setting, err := files.allowed(bucket, "read")
	if err != nil {
		return platform.FileInfo{}, err
	}
	info, err := files.storage.Info(platform.WithFileTenant(ctx, files.tenant), bucket, name)
	if err != nil {
		return platform.FileInfo{}, err
	}
	if info.Size > setting.Limit {
		return platform.FileInfo{}, Status{Code: 413, Message: "the file exceeds its size limit"}
	}
	return info, nil
}

// SignedURL grants temporary GET access to a declared object.
func (files Files) SignedURL(ctx context.Context, bucket, name string, ttl time.Duration) (string, error) {
	if _, err := files.allowed(bucket, "read"); err != nil {
		return "", err
	}
	return files.storage.SignedURL(platform.WithFileTenant(ctx, files.tenant), bucket, name, ttl)
}

func (files Files) allowed(bucket string, mode string) (FilePolicy, error) {
	if files.storage == nil {
		return FilePolicy{}, platform.ErrUnavailable
	}
	setting, found := files.policy[bucket]
	if !found || (setting.Mode != mode && (mode != "read" || setting.Mode != "write")) {
		return FilePolicy{}, platform.ErrRejected
	}
	if setting.Limit <= 0 {
		return FilePolicy{}, platform.ErrRejected
	}
	return setting, nil
}

type boundedFile struct {
	io.ReadCloser
	limit int64
	count int64
}

func (file *boundedFile) Read(buffer []byte) (int, error) {
	if file.count == file.limit {
		var probe [1]byte
		count, err := file.ReadCloser.Read(probe[:])
		if count != 0 {
			return 0, Status{Code: 413, Message: "the file exceeds its size limit"}
		}
		return 0, err
	}
	if int64(len(buffer)) > file.limit-file.count {
		buffer = buffer[:file.limit-file.count]
	}
	count, err := file.ReadCloser.Read(buffer)
	file.count += int64(count)
	return count, err
}

type boundedInput struct {
	reader   io.Reader
	limit    int64
	count    int64
	exceeded bool
}

func (reader *boundedInput) Read(buffer []byte) (int, error) {
	if reader.count == reader.limit {
		var probe [1]byte
		count, err := reader.reader.Read(probe[:])
		if count != 0 {
			reader.exceeded = true
			return 0, errors.New("file exceeds its size limit")
		}
		return 0, err
	}
	if reader.count > reader.limit {
		reader.exceeded = true
		return 0, errors.New("file exceeds its size limit")
	}
	if int64(len(buffer)) > reader.limit-reader.count {
		buffer = buffer[:reader.limit-reader.count]
	}
	count, err := reader.reader.Read(buffer)
	reader.count += int64(count)
	return count, err
}

type measuredFiles struct{ platform.Files }

func (files measuredFiles) Open(ctx context.Context, bucket, name string) (io.ReadCloser, platform.FileInfo, error) {
	started := time.Now()
	body, info, err := files.Files.Open(ctx, bucket, name)
	recordFileAttempt(ctx, started, err)
	return body, info, err
}

func (files measuredFiles) Save(ctx context.Context, bucket, name string, body io.Reader, info platform.FileInfo, options platform.SaveOptions) (platform.FileInfo, error) {
	started := time.Now()
	saved, err := files.Files.Save(ctx, bucket, name, body, info, options)
	recordFileAttempt(ctx, started, err)
	return saved, err
}

func (files measuredFiles) Info(ctx context.Context, bucket, name string) (platform.FileInfo, error) {
	started := time.Now()
	info, err := files.Files.Info(ctx, bucket, name)
	recordFileAttempt(ctx, started, err)
	return info, err
}

func (files measuredFiles) SignedURL(ctx context.Context, bucket, name string, ttl time.Duration) (string, error) {
	started := time.Now()
	link, err := files.Files.SignedURL(ctx, bucket, name, ttl)
	recordFileAttempt(ctx, started, err)
	return link, err
}

func recordFileAttempt(ctx context.Context, started time.Time, err error) {
	if runtime, _ := ctx.Value(metricRuntimeKey{}).(*Runtime); runtime != nil {
		outcome := "ok"
		if err != nil {
			outcome = "failed"
		}
		runtime.recordOutside(ctx, time.Since(started), "files", outcome)
	}
}
