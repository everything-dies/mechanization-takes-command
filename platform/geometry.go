package platform

import (
	"fmt"

	"github.com/twpayne/go-geom"
)

// GeomValue converts the area to a PostGIS multipolygon.
func (area Area) GeomValue() (geom.T, error) {
	polygons := make([][][]geom.Coord, len(area.Polygons))
	for polygonIndex, polygon := range area.Polygons {
		polygons[polygonIndex] = make([][]geom.Coord, len(polygon))
		for ringIndex, ring := range polygon {
			coordinates := make([]geom.Coord, len(ring))
			for pointIndex, point := range ring {
				coordinates[pointIndex] = geom.Coord{point.Lon, point.Lat}
			}
			polygons[polygonIndex][ringIndex] = coordinates
		}
	}
	return geom.NewMultiPolygon(geom.XY).SetSRID(4326).SetCoords(polygons)
}

// ScanGeom decodes a PostGIS multipolygon into the area.
func (area *Area) ScanGeom(geometry geom.T) error {
	multiPolygon, ok := geometry.(*geom.MultiPolygon)
	if !ok || multiPolygon.Layout() != geom.XY || multiPolygon.SRID() != 4326 {
		return fmt.Errorf("%w: expected an XY multipolygon with SRID 4326", ErrRejected)
	}
	polygons := multiPolygon.Coords()
	result := make([][][]Point, len(polygons))
	for polygonIndex, polygon := range polygons {
		result[polygonIndex] = make([][]Point, len(polygon))
		for ringIndex, ring := range polygon {
			points := make([]Point, len(ring))
			for pointIndex, coordinate := range ring {
				points[pointIndex] = Point{Lon: coordinate[0], Lat: coordinate[1]}
			}
			result[polygonIndex][ringIndex] = points
		}
	}
	area.Polygons = result
	return nil
}
