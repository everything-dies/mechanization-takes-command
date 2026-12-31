package factory

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/fake"
)

type importBlobFilesFixture struct {
	platform.Files
	source io.ReadCloser
	size   int64
}

type importBlobSource struct {
	source    io.ReadCloser
	remaining int64
	failure   error
}

func (source *importBlobSource) Read(p []byte) (int, error) {
	n, err := source.source.Read(p)
	source.remaining -= int64(n)
	if errors.Is(err, io.EOF) && source.remaining > 0 {
		err = io.ErrUnexpectedEOF
	}
	if err != nil && !errors.Is(err, io.EOF) {
		source.failure = err
	}
	return n, err
}

type importBlobReader struct {
	source *importBlobSource
	gzip   *gzip.Reader
}

func (reader *importBlobReader) Read(p []byte) (int, error) {
	var err error
	if reader.gzip == nil {
		reader.gzip, err = gzip.NewReader(reader.source)
		if err != nil {
			return 0, reader.translate(err)
		}
	}
	n, err := reader.gzip.Read(p)
	return n, reader.translate(err)
}
func (reader *importBlobReader) translate(err error) error {
	if reader.source.failure != nil {
		return reader.source.failure
	}
	if errors.Is(err, gzip.ErrHeader) || errors.Is(err, gzip.ErrChecksum) || errors.Is(err, io.ErrUnexpectedEOF) {
		return platform.FieldError{Field: "file", Message: "is not valid gzip"}
	}
	return err
}
func (reader *importBlobReader) Close() error { return reader.source.source.Close() }
func (files importBlobFilesFixture) Open(_ context.Context, _, _ string) (io.ReadCloser, platform.FileInfo, error) {
	return &importBlobReader{source: &importBlobSource{source: files.source, remaining: files.size}}, platform.FileInfo{}, nil
}
func importBlobFiles(test *testing.T, source io.ReadCloser, size int) platform.Files {
	test.Helper()
	return importBlobFilesFixture{Files: fake.NewFiles("imports"), source: source, size: int64(size)}
}

type importPreparationStore struct {
	concurrencyStore
	preparation context.Context
}

func (store importPreparationStore) WithRegionalLock(ctx context.Context, _, _ string, prepare, commit func(context.Context) error) (bool, error) {
	if err := prepare(store.preparation); err != nil {
		return true, err
	}
	return true, commit(ctx)
}

type blockedBlobSource struct {
	prefix  *bytes.Reader
	blocked chan struct{}
	closed  chan struct{}
	stop    sync.Once
}

func (source *blockedBlobSource) Read(buffer []byte) (int, error) {
	if source.prefix.Len() > 0 {
		return source.prefix.Read(buffer)
	}
	close(source.blocked)
	<-source.closed
	return 0, io.ErrClosedPipe
}

func (source *blockedBlobSource) Close() error {
	source.stop.Do(func() { close(source.closed) })
	return nil
}

func TestBlobFileConsumerClosesSourceOnPreparationCancellation(test *testing.T) {
	ctx, cancel := context.WithTimeout(test.Context(), importTestTimeout)
	defer cancel()
	preparation, endPreparation := context.WithCancel(ctx)
	defer endPreparation()
	body := occupancyGzip(test)
	const gzipFooterBytes = 8
	source := &blockedBlobSource{
		prefix:  bytes.NewReader(body[:len(body)-gzipFooterBytes]),
		blocked: make(chan struct{}), closed: make(chan struct{}),
	}
	defer func() { _ = source.Close() }()
	queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
	var handled atomic.Int32
	handler := startOccupancy(test, importPreparationStore{preparation: preparation}, importBlobFiles(test, source, len(body)), queue, &handled)
	message := importMessage("central.csv.gz")
	message.Attempt = 1
	outcome := make(chan error, 1)
	go func() { outcome <- handler(ctx, message) }()
	awaitImport(test, ctx, source.blocked)
	endPreparation()
	awaitImport(test, ctx, source.closed)
	if err := importResult(test, ctx, outcome); !errors.Is(err, context.Canceled) || handled.Load() != 0 || len(queue.DeadLetters()) != 0 {
		test.Fatalf("cancelled preparation: error %v, Handle calls %d, dead letters %v", err, handled.Load(), queue.DeadLetters())
	}
}

func TestBlobFileConsumerDistinguishesReadErrorsFromBadGzip(test *testing.T) {
	body := occupancyGzip(test)
	badHeader := bytes.Clone(body)
	badHeader[0] = 0
	badChecksum := bytes.Clone(body)
	const gzipFooterBytes = 8
	badChecksum[len(body)-gzipFooterBytes] ^= 0xff
	for _, fixture := range []struct {
		name      string
		prefix    []byte
		sourceErr error
	}{
		{name: "header read interrupted", sourceErr: io.ErrUnexpectedEOF},
		{name: "body read interrupted", prefix: body[:len(body)/2], sourceErr: io.ErrUnexpectedEOF},
		{name: "early EOF", prefix: body[:len(body)/2], sourceErr: io.EOF},
		{name: "complete truncated object", prefix: body[:len(body)-1]},
		{name: "bad header", prefix: badHeader},
		{name: "bad checksum", prefix: badChecksum},
	} {
		test.Run(fixture.name, func(test *testing.T) {
			var source io.Reader = bytes.NewReader(fixture.prefix)
			size := len(fixture.prefix)
			if fixture.sourceErr != nil {
				source = io.MultiReader(source, iotest.ErrReader(fixture.sourceErr))
				size = len(body)
			}
			queue := &fake.Queue{Topics: map[string]bool{importTopic: true}}
			var handled atomic.Int32
			ctx := test.Context()
			handler := startOccupancy(test, importPreparationStore{preparation: ctx}, importBlobFiles(test, io.NopCloser(source), size), queue, &handled)
			message := importMessage("central.csv.gz")
			message.Attempt = 1
			err := handler(ctx, message)
			if handled.Load() != 0 {
				test.Fatalf("invalid input reached Handle %d times", handled.Load())
			}
			dead := queue.DeadLetters()
			if fixture.sourceErr == nil {
				want := safeReason(platform.FieldError{Field: "file", Message: "is not valid gzip"})
				if err != nil || len(dead) != 1 || dead[0].Reason != want {
					test.Fatalf("bad gzip: error %v, dead letters %v, want %q", err, dead, want)
				}
			} else if !errors.Is(err, io.ErrUnexpectedEOF) || len(dead) != 0 {
				test.Fatalf("source read: error %v, dead letters %v", err, dead)
			}
		})
	}
}
