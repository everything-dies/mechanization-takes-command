package store_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/postgres"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform/storetest"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store/tables"
)

func TestShapeCoversAndOverlaps(test *testing.T) {
	database := postgres.New(storetest.New(test, `INSERT INTO public.zones (tenant, id, name, boundary) VALUES
		('lisbon', 'overlap', 'Overlap', ST_Multi(ST_MakeEnvelope(11, 21, 13, 23, 4326))),
		('lisbon', 'inside', 'Inside', ST_Multi(ST_MakeEnvelope(10.2, 20.2, 10.4, 20.4, 4326))),
		('lisbon', 'discard', 'Discard', ST_Multi(ST_MakeEnvelope(10.5, 20.5, 11, 21, 4326))),
		('lisbon', 'touch', 'Touch', ST_Multi(ST_MakeEnvelope(12, 20, 14, 22, 4326))),
		('lisbon', 'apart', 'Apart', ST_Multi(ST_MakeEnvelope(15, 20, 16, 22, 4326))),
		('porto', 'other-city', 'Other city', ST_Multi(ST_MakeEnvelope(10, 20, 12, 22, 4326)))`))
	ctx := test.Context()
	zones := tables.Zones
	boundary, boundaryError := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[10,20],[12,20],[12,22],[10,22],[10,20]]]}`))
	if boundaryError != nil {
		test.Fatal(boundaryError)
	}
	run(test, database, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		if err := zones.DeleteWhere(ctx, transaction, store.All(zones.C.Boundary.Overlaps(boundary), zones.C.ID.Is("discard"))); err != nil {
			return err
		}
		if _, err := zones.Put(ctx, transaction, tables.Zone{ID: "central", Name: "Central", Boundary: boundary}, platform.Absent); err != nil {
			return err
		}
		for _, fixture := range []struct {
			name  string
			point platform.Point
			count int64
		}{
			{"inside", platform.Point{Lon: 10.8, Lat: 20.8}, 1},
			{"outside", platform.Point{Lon: 9, Lat: 21}, 0},
			{"border", platform.Point{Lon: 10, Lat: 21}, 1},
		} {
			count, err := zones.Count(ctx, transaction, zones.C.Boundary.Covers(fixture.point))
			if err != nil || count != fixture.count {
				test.Errorf("Covers %s = %d, %v", fixture.name, count, err)
			}
		}
		matching, err := zones.Find(ctx, transaction, store.All(zones.C.Boundary.Overlaps(boundary), zones.C.ID.Not("central")))
		if err != nil {
			return err
		}
		identifiers := make([]string, 0, len(matching))
		for _, zone := range matching {
			identifiers = append(identifiers, zone.ID)
		}
		if !slices.Equal(identifiers, []string{"inside", "overlap"}) {
			test.Errorf("Overlaps = %v, want inside and overlap", identifiers)
		}
		return nil
	})
	bowTie, boundaryError := platform.NewArea([]byte(`{"type":"Polygon","coordinates":[[[0,0],[1,1],[0,1],[1,0],[0,0]]]}`))
	if boundaryError != nil {
		test.Fatal(boundaryError)
	}
	transactionError := database.Transaction(ctx, platform.TxOptions{Tenant: "lisbon"}, func(transaction platform.Tx) error {
		_, err := zones.Put(ctx, transaction, tables.Zone{ID: "invalid", Name: "Invalid", Boundary: bowTie}, platform.Absent)
		return err
	})
	if !errors.Is(transactionError, platform.ErrRejected) {
		test.Errorf("database accepted invalid topology: %v", transactionError)
	}
}
