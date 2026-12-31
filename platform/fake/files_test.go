package fake

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/platform"
)

func TestFilesScopeAndSave(test *testing.T) {
	files := NewFiles("reports")
	ctx := platform.WithFileTenant(test.Context(), "lisbon")
	info, err := files.Save(ctx, "reports", "report.gz", strings.NewReader("hello"), platform.FileInfo{ContentType: "text/plain"}, platform.SaveOptions{IfAbsent: true})
	if err != nil || info.Size == 0 || info.Checksum == "" {
		test.Fatalf("save: %+v %v", info, err)
	}
	reader, got, err := files.Open(ctx, "reports", "report.gz")
	if err != nil {
		test.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || string(data) != "hello" || got != info {
		test.Fatalf("open: %q %+v %v", data, got, err)
	}
	if _, err = files.Info(platform.WithFileTenant(test.Context(), "porto"), "reports", "report.gz"); !errors.Is(err, platform.ErrNotFound) {
		test.Fatalf("tenant isolation: %v", err)
	}
	if _, err = files.SignedURL(ctx, "reports", "report.gz", time.Hour); err != nil {
		test.Fatal(err)
	}
	if _, err = files.SignedURL(ctx, "reports", "report.gz", time.Hour+1); !errors.Is(err, platform.ErrRejected) {
		test.Fatalf("ttl: %v", err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, saveErr := files.Save(ctx, "reports", "once", strings.NewReader("x"), platform.FileInfo{}, platform.SaveOptions{IfAbsent: true})
			if saveErr == nil {
				mu.Lock()
				successes++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if successes != 1 {
		test.Fatalf("successful conditional saves: %d", successes)
	}
	if err = files.Delete(ctx, "reports", "report.gz"); err != nil {
		test.Fatal(err)
	}
	if _, err = files.Info(ctx, "reports", "report.gz"); !errors.Is(err, platform.ErrNotFound) {
		test.Fatal(err)
	}
	if _, err = files.Info(context.Background(), "reports", "../secret"); !errors.Is(err, platform.ErrRejected) {
		test.Fatal(err)
	}
}
