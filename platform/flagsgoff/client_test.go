package flagsgoff

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/blobfiles"
	"github.com/open-feature/go-sdk/openfeature"
	"gocloud.dev/blob"
)

func TestInProcessProviderReloadsAndKeepsTheLastGoodDataset(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		const dataset = `{"pilot-max-arms":{"variations":{"current":%d},"defaultRule":{"variation":"current"}}}`
		bucket, files := openFlagBucket(test)
		reads := make(chan struct{}, 1)
		ctx := test.Context()
		write := func(data string) {
			test.Helper()
			if err := bucket.WriteAll(ctx, "dataset.json", []byte(data), nil); err != nil {
				test.Fatal(err)
			}
		}
		awaitRead := func() {
			test.Helper()
			select {
			case <-reads:
			case <-time.After(1500 * time.Millisecond):
				test.Fatal("the provider did not read the dataset on the next poll")
			}
			synctest.Wait()
		}
		write(fmt.Sprintf(dataset, 2))
		client, err := Open(ctx, observedFlagFiles{Files: files, reads: reads}, time.Second)
		if err != nil {
			test.Fatal(err)
		}
		defer func() {
			if err := client.Close(ctx); err != nil {
				test.Error(err)
			}
		}()
		awaitRead()
		assert := func(want int64, revision string) string {
			test.Helper()
			target := openfeature.NewEvaluationContext("lisbon", nil)
			value, err := client.IntValue(ctx, "pilot-max-arms", 0, target)
			if err != nil || value != want {
				test.Fatalf("flag = %d, %v; want %d", value, err, want)
			}
			current, err := client.Revision(ctx)
			if err != nil || current == "" || (revision != "" && current != revision) {
				test.Fatalf("revision = %q, %v; expected %q", current, err, revision)
			}
			return current
		}
		initial := assert(2, "")
		write(fmt.Sprintf(dataset, 3))
		awaitRead()
		updated := assert(3, "")
		if updated == initial {
			test.Fatal("the updated dataset did not get a new revision")
		}
		write(`{"pilot-max-arms":{}}`)
		awaitRead()
		assert(3, updated)
	})
}

func TestInProcessProviderRejectsAnEmptyBucketAtStartup(test *testing.T) {
	_, files := openFlagBucket(test)
	ctx := test.Context()
	client, err := Open(ctx, files, time.Second)
	if client != nil {
		if closeErr := client.Close(ctx); closeErr != nil {
			test.Error(closeErr)
		}
		test.Fatal("Open returned a client for an empty bucket")
	}
	if err == nil || !strings.Contains(err.Error(), platform.ErrNotFound.Error()) {
		test.Fatalf("Open with an empty bucket = %v, want missing dataset", err)
	}
}

func openFlagBucket(test *testing.T) (*blob.Bucket, *blobfiles.Files) {
	test.Helper()
	bucket, err := blob.OpenBucket(test.Context(), "mem://")
	if err != nil {
		test.Fatal(err)
	}
	files := blobfiles.New(map[string]*blob.Bucket{"flags": bucket}, map[string]string{"flags": "region"})
	test.Cleanup(func() {
		if err := files.Close(); err != nil {
			test.Error(err)
		}
	})
	return bucket, files
}

type observedFlagFiles struct {
	platform.Files
	reads chan<- struct{}
}

func (files observedFlagFiles) Open(ctx context.Context, bucket string, name string) (io.ReadCloser, platform.FileInfo, error) {
	reader, info, err := files.Files.Open(ctx, bucket, name)
	select {
	case files.reads <- struct{}{}:
	case <-ctx.Done():
	}
	return reader, info, err
}
