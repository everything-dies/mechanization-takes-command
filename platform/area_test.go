package platform_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestAreaGeoJSON(test *testing.T) {
	const polygon = `{"type":"Polygon","coordinates":[[[10,20],[11,20],[11,21],[10,20]]]}`
	const multipolygon = `{"type":"MultiPolygon","coordinates":[[[[10,20],[11,20],[11,21],[10,20]]]]}`
	area, err := platform.NewArea([]byte(polygon))
	if err != nil {
		test.Fatal(err)
	}
	encoded, err := json.Marshal(area)
	if err != nil || string(encoded) != multipolygon {
		test.Fatalf("GeoJSON = %s, %v", encoded, err)
	}
	var decoded platform.Area
	if decodeError := json.Unmarshal(encoded, &decoded); decodeError != nil || !reflect.DeepEqual(area, decoded) {
		test.Fatalf("multipolygon round trip: %v", decodeError)
	}
	geometry, err := area.GeomValue()
	if err != nil || geometry.SRID() != 4326 {
		test.Fatalf("expected WGS 84 geometry: %v, %v", geometry, err)
	}
	geometry.FlatCoords()[0] = 50
	if encoded, err := json.Marshal(area); err != nil || string(encoded) != multipolygon {
		test.Fatalf("mutated GeoJSON = %s, %v", encoded, err)
	}
}

func TestAreaRejectsMalformedGeoJSON(test *testing.T) {
	for _, invalid := range []string{
		`null`,
		`{"type":"Point","coordinates":[1,2]}`,
		`{"type":"MultiPolygon","coordinates":[]}`,
		`{"type":"MultiPolygon","coordinates":[[],[[[0,0],[1,0],[1,1],[0,0]]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[0,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[181,0],[1,1],[0,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,91],[1,1],[0,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,null],[1,1],[0,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0,0],[1,0,0],[1,1,0],[0,0,0]]]}`,
	} {
		var decoded struct{ Area platform.Area }
		var field platform.FieldError
		err := json.Unmarshal([]byte(`{"area":`+invalid+`}`), &decoded)
		if !errors.As(err, &field) || field.Field != "area" {
			test.Errorf("GeoJSON %s produced %v", invalid, err)
		}
	}
}
