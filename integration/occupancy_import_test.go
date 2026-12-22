package integration

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	importoccupancyfile "github.com/fernandocamargo/contracts-experiment/service-contracts/features/import-occupancy-file"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

type cityOccupancyFiles struct {
	platform.Files
	objects map[string][]byte
}

func (files cityOccupancyFiles) Open(ctx context.Context, bucket, name string) (io.ReadCloser, platform.FileInfo, error) {
	city, _ := platform.TenantFromContext(ctx)
	body, found := files.objects[city+"/"+name]
	if bucket != "imports" || !found {
		return nil, platform.FileInfo{}, platform.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(body)), platform.FileInfo{Size: int64(len(body))}, nil
}

func gzipOccupancy(test *testing.T, data string) []byte {
	test.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := io.Copy(writer, strings.NewReader(data)); err != nil {
		test.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		test.Fatal(err)
	}
	return compressed.Bytes()
}

func TestImportOccupancyFileWritesRowsOnceAndIsolatesCities(test *testing.T) {
	const (
		topic  = "occupancy.files"
		object = "hourly.csv.gz"
		hour   = "2026-06-10T08:00:00Z"
		header = "facility,hour,occupied\n"
	)
	deps := check.Dependencies(storetest.New(test))
	deps.Region = "eu-central"
	deps.Queue = &fake.Queue{Topics: map[string]bool{topic: true}}
	deps.Files = cityOccupancyFiles{objects: map[string][]byte{
		"lisbon/" + object: gzipOccupancy(test, header+"central,"+hour+",14\nriverside,"+hour+",27\n"),
		"porto/" + object:  gzipOccupancy(test, header+"uptown,"+hour+",21\n"),
	}}
	service := check.Start(test, deps, importoccupancyfile.NewService)
	ctx := test.Context()
	for _, city := range []string{"porto", "lisbon", "lisbon"} {
		message := platform.Message{
			ID: "occupancy/" + city, Topic: topic, Attempt: 1,
			Body: check.Body(test, importoccupancyfile.Event{City: city, Object: object}),
		}
		if err := check.Deliver(ctx, service, message); err != nil {
			test.Fatal(err)
		}
	}

	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		for _, expected := range []struct {
			facility string
			occupied int64
		}{{"central", 14}, {"riverside", 27}} {
			row, err := tables.FacilityOccupancies.Get(ctx, tx, expected.facility+"/"+hour)
			if err != nil {
				return err
			}
			if row.Facility != expected.facility || row.Occupied != expected.occupied || row.Version != 1 {
				return fmt.Errorf("occupancy row after duplicate delivery: %+v", row)
			}
		}
		if _, err := tables.FacilityOccupancies.Get(ctx, tx, "uptown/"+hour); !errors.Is(err, platform.ErrNotFound) {
			return errors.Join(errors.New("Porto occupancy lookup in Lisbon should return not found"), err)
		}
		return nil
	})
	check.Transaction(test, deps.Store, "porto", func(tx platform.Tx) error {
		_, err := tables.FacilityOccupancies.Get(ctx, tx, "uptown/"+hour)
		return err
	})
}
