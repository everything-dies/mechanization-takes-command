package platform

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/twpayne/go-geom"
	"github.com/twpayne/go-geom/encoding/geojson"
)

// Point is a WGS 84 point in longitude, latitude order.
type Point struct {
	// Lon is longitude in degrees.
	Lon float64
	// Lat is latitude in degrees.
	Lat float64
}

// Valid reports whether the point is within WGS 84 coordinate ranges.
func (point Point) Valid() bool {
	return point.Lon >= -180 && point.Lon <= 180 && point.Lat >= -90 && point.Lat <= 90
}

// Area holds a WGS 84 multipolygon whose topology is checked by PostGIS when stored.
type Area struct {
	geometry *geom.MultiPolygon
}

var invalidArea = FieldError{Field: "area", Message: "must be a GeoJSON Polygon or MultiPolygon with closed rings and WGS 84 coordinates"}

// NewArea reads a GeoJSON Polygon or MultiPolygon and checks its rings and coordinates.
func NewArea(data []byte) (Area, error) {
	var encoded geojson.Geometry
	if err := json.Unmarshal(data, &encoded); err != nil || encoded.CRS != nil || encoded.Coordinates == nil ||
		bytes.Contains(*encoded.Coordinates, []byte("null")) {
		return Area{}, invalidArea
	}
	geometry, err := encoded.Decode()
	if err != nil {
		return Area{}, invalidArea
	}
	var multipolygon *geom.MultiPolygon
	switch geometry := geometry.(type) {
	case *geom.Polygon:
		multipolygon = geom.NewMultiPolygon(geometry.Layout())
		if err := multipolygon.Push(geometry); err != nil {
			return Area{}, invalidArea
		}
	case *geom.MultiPolygon:
		multipolygon = geometry
	default:
		return Area{}, invalidArea
	}
	if !validArea(multipolygon) {
		return Area{}, invalidArea
	}
	return Area{geometry: multipolygon.SetSRID(4326)}, nil
}

func validArea(multipolygon *geom.MultiPolygon) bool {
	if multipolygon == nil || multipolygon.Layout() != geom.XY || multipolygon.NumPolygons() == 0 {
		return false
	}
	for polygon := range multipolygon.NumPolygons() {
		rings := multipolygon.Polygon(polygon).Coords()
		if len(rings) == 0 {
			return false
		}
		for _, ring := range rings {
			if len(ring) < 4 || !ring[0].Equal(geom.XY, ring[len(ring)-1]) {
				return false
			}
			for _, coordinate := range ring {
				if !(Point{Lon: coordinate[0], Lat: coordinate[1]}).Valid() {
					return false
				}
			}
		}
	}
	return true
}

// MarshalJSON writes a GeoJSON MultiPolygon.
func (area Area) MarshalJSON() ([]byte, error) {
	if area.geometry == nil {
		return nil, invalidArea
	}
	return geojson.Marshal(area.geometry)
}

// UnmarshalJSON reads a GeoJSON Polygon or MultiPolygon.
func (area *Area) UnmarshalJSON(data []byte) error {
	decoded, err := NewArea(data)
	if err == nil {
		*area = decoded
	}
	return err
}

// GeomValue converts the area to a PostGIS multipolygon.
func (area Area) GeomValue() (geom.T, error) {
	if area.geometry == nil {
		return nil, fmt.Errorf("%w: %w", ErrRejected, invalidArea)
	}
	return area.geometry.Clone(), nil
}

// ScanGeom reads a PostGIS multipolygon with SRID 4326.
func (area *Area) ScanGeom(geometry geom.T) error {
	multipolygon, ok := geometry.(*geom.MultiPolygon)
	if !ok || !validArea(multipolygon) || multipolygon.SRID() != 4326 {
		return fmt.Errorf("%w: expected an XY multipolygon with SRID 4326", ErrRejected)
	}
	area.geometry = multipolygon.Clone()
	return nil
}
