package flagsgoff

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/open-feature/go-sdk/openfeature"
)

func TestInProcessProviderReloadsAndKeepsTheLastGoodDataset(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		const dataset = `{"pilot-max-arms":{"variations":{"current":%d},"defaultRule":{"variation":"current"}}}`
		files := &flagFiles{}
		initialData := fmt.Sprintf(dataset, 2)
		files.data.Store(&initialData)
		ctx := test.Context()
		client, err := Open(ctx, files, time.Second)
		if err != nil {
			test.Fatal(err)
		}
		defer func() {
			if err := client.Close(ctx); err != nil {
				test.Error(err)
			}
		}()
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
		synctest.Wait()
		updatedData := fmt.Sprintf(dataset, 3)
		files.data.Store(&updatedData)
		time.Sleep(time.Second)
		synctest.Wait()
		updated := assert(3, "")
		if updated == initial {
			test.Fatal("the updated dataset did not get a new revision")
		}
		brokenData := `{"pilot-max-arms":{}}`
		files.data.Store(&brokenData)
		time.Sleep(time.Second)
		synctest.Wait()
		assert(3, updated)
	})
}

type flagFiles struct {
	platform.Files
	data atomic.Pointer[string]
}

func (files *flagFiles) Open(_ context.Context, bucket string, name string) (io.ReadCloser, platform.FileInfo, error) {
	if bucket != "flags" || name != "dataset.json" {
		return nil, platform.FileInfo{}, fmt.Errorf("unexpected file %s/%s", bucket, name)
	}
	return io.NopCloser(strings.NewReader(*files.data.Load())), platform.FileInfo{}, nil
}
