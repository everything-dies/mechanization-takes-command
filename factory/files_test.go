package factory

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

type testFiles struct{ body []byte }

func (files *testFiles) Open(context.Context, string, string) (io.ReadCloser, platform.FileInfo, error) {
	return io.NopCloser(bytes.NewReader(files.body)), platform.FileInfo{Size: int64(len(files.body))}, nil
}
func (files *testFiles) Save(_ context.Context, _ string, _ string, body io.Reader, _ platform.FileInfo, _ platform.SaveOptions) (platform.FileInfo, error) {
	value, err := io.ReadAll(body)
	if err == nil {
		files.body = value
	}
	return platform.FileInfo{Size: int64(len(value))}, err
}
func (files *testFiles) Info(context.Context, string, string) (platform.FileInfo, error) {
	return platform.FileInfo{Size: int64(len(files.body))}, nil
}

func (*testFiles) SignedURL(context.Context, string, string, time.Duration) (string, error) {
	return "", platform.ErrUnavailable
}

func TestScopedFilesEnforceModeAndSize(test *testing.T) {
	if _, exists := reflect.TypeOf(Env{}).FieldByName("Files"); exists {
		test.Fatal("transaction Env exposes a file handle")
	}
	storage := &testFiles{body: []byte("four")}
	files := NewFiles(storage, "lisbon", map[string]FilePolicy{"imports": {Mode: "read", Limit: 3}})
	if _, _, err := files.Open(context.Background(), "imports", "zones.csv"); err == nil {
		test.Fatal("oversized file passed")
	} else {
		var status Status
		if !errors.As(err, &status) || status.Code != 413 {
			test.Fatalf("oversized file error = %v, want 413", err)
		}
	}
	if _, err := files.Save(context.Background(), "imports", "zones.csv", strings.NewReader("x"), platform.FileInfo{}, platform.SaveOptions{}); err == nil {
		test.Fatal("write to read-only bucket passed")
	}
	if _, _, err := files.Open(context.Background(), "other", "zones.csv"); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("undeclared bucket error = %v", err)
	}
	files = NewFiles(storage, "lisbon", map[string]FilePolicy{"imports": {Mode: "write", Limit: 3}})
	if _, err := files.Save(context.Background(), "imports", "zones.csv", strings.NewReader("four"), platform.FileInfo{}, platform.SaveOptions{}); err == nil {
		test.Fatal("oversized save passed")
	}
	if string(storage.body) != "four" {
		test.Fatalf("failed save changed the old object to %q", storage.body)
	}
}
