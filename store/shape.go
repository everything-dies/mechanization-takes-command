package store

import (
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/huandu/go-sqlbuilder"
)

// Shape adds spatial filters to a WGS 84 area column.
type Shape[Row any] struct{ Column[platform.Area, Row] }

// Covers matches areas containing the point in their interior or on their boundary.
func (column Shape[Row]) Covers(point platform.Point) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		identifier := column.identifier()
		position := "public.ST_SetSRID(public.ST_MakePoint(" +
			condition.Var(point.Lon) + ", " + condition.Var(point.Lat) + "), 4326)"
		return "(" + identifier + " OPERATOR(public.&&) " + position + " AND public.ST_Covers(" + identifier + ", " + position + "))"
	}}
}

// Overlaps matches areas sharing interior surface with the supplied area.
func (column Shape[Row]) Overlaps(area platform.Area) Filter[Row] {
	return Filter[Row]{build: func(condition *sqlbuilder.Cond) string {
		identifier := column.identifier()
		argument := condition.Var(area) + "::public.geometry"
		return "(" + identifier + " OPERATOR(public.&&) " + argument + " AND public.ST_Relate(" + identifier + ", " + argument + ", '2********'))"
	}}
}
