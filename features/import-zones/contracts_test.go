package importzones

import (
	"testing"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
)

func TestParseGeoJSONUsesThePlatformArea(test *testing.T) {
	file := factory.File{Data: []byte(`{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"code":"A1","name":"Central"},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}}]}`)}
	var input Input
	if err := Parse(file, &input); err != nil {
		test.Fatal(err)
	}
	if err := Validate(input); err != nil {
		test.Fatal(err)
	}
	if len(input.Zones) != 1 || input.Zones[0].Code != "A1" {
		test.Fatalf("parsed zones = %+v", input.Zones)
	}
}
