package integration

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/features/check"
	importoccupancyfile "github.com/fernandocamargo/contracts-experiment/service-contracts/features/import-occupancy-file"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/blobfiles"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/fake"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
	"gocloud.dev/blob"
	"gocloud.dev/blob/memblob"
)

func TestImportOccupancyFileWritesRowsOnceAndIsolatesCities(test *testing.T) {
	const (
		topic  = "occupancy.files"
		object = "hourly.csv.gz"
		hour   = "2026-06-10T08:00:00Z"
		header = "facility,hour,occupied\n"
	)
	deps := check.ConsumerDependencies(storetest.New(test))
	deps.Region = "eu-central"
	deps.Queue = &fake.Queue{Topics: map[string]bool{topic: true}}
	ctx := test.Context()
	files := blobfiles.New(map[string]*blob.Bucket{"imports": memblob.OpenBucket(nil)}, map[string]string{"imports": "tenant"})
	test.Cleanup(func() {
		if err := files.Close(); err != nil {
			test.Error(err)
		}
	})
	for city, csv := range map[string]string{
		"lisbon": header + "central," + hour + ",14\nriverside," + hour + ",27\n",
		"porto":  header + "uptown," + hour + ",21\n",
	} {
		if _, err := files.Save(platform.WithFileTenant(ctx, city), "imports", object, strings.NewReader(csv), platform.FileInfo{}, platform.SaveOptions{}); err != nil {
			test.Fatal(err)
		}
	}
	deps.Files = files
	service := check.Start(test, deps, importoccupancyfile.NewService)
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
