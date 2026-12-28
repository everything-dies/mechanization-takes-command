package listfacilities_test

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/features/check"
	listfacilities "github.com/everything-dies/mechanization-takes-command/features/list-facilities"
	"github.com/everything-dies/mechanization-takes-command/platform"
	"github.com/everything-dies/mechanization-takes-command/platform/storetest"
	"github.com/everything-dies/mechanization-takes-command/store"
	"github.com/everything-dies/mechanization-takes-command/store/migrations"
	"github.com/everything-dies/mechanization-takes-command/store/tables"
)

const facilitiesRoute = "/cities/lisbon/facilities"

// TestMain runs the tests with PostgreSQL fixture cleanup.
func TestMain(tests *testing.M) { storetest.Run(tests, migrations.Files) }

// TestFacilityPagesStayStableAcrossInsertsAndDeletes checks seek order and filtered totals under changes.
func TestFacilityPagesStayStableAcrossInsertsAndDeletes(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	check.Zone(test, deps, "lisbon")
	check.Zone(test, deps, "porto")
	ctx := test.Context()
	unchanged := make(map[string]bool, 1000)
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		for index := range 1000 {
			identifier, name := fmt.Sprintf("facility-%04d", index), fmt.Sprintf("Parking %02d", index/20)
			if err := putFacility(test, deps, tx, identifier, name, "garage", 0); err != nil {
				return err
			}
			unchanged[identifier] = true
		}
		return putFacility(test, deps, tx, "curb", "Parking Curb", "curb", 0)
	})
	check.Transaction(test, deps.Store, "porto", func(tx platform.Tx) error {
		return putFacility(test, deps, tx, "porto", "Parking Porto", "garage", 0)
	})
	service := check.Start(test, deps, listfacilities.NewService)
	seen := map[string]bool{}
	const firstDeleted, lastDeleted = "facility-0000", "facility-0999"
	query := url.Values{"kind": {"garage"}, "zone": {"central"}, "name": {"parking"}, "size": {"37"}}
	pages := 0
	for {
		pages++
		response := check.Request(ctx, service, http.MethodGet, facilitiesRoute+"?"+query.Encode(), "other-city", "")
		if response.Code != http.StatusOK {
			test.Fatalf("page %d: %d %s", pages, response.Code, response.Body)
		}
		page := check.Decode[factory.ListPage[listfacilities.Output]](test, response)
		check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
			filter := store.All(tables.Facilities.C.Kind.Is("garage"), tables.Facilities.C.Name.Has("parking"), tables.Facilities.C.ZoneID.Is("central"))
			count, err := tables.Facilities.Count(ctx, tx, filter)
			if err == nil && (page.Total == nil || *page.Total != count) {
				test.Errorf("page %d total does not equal filtered count %d: %s", pages, count, response.Body)
			}
			return err
		})
		for _, item := range page.Items {
			if seen[item.ID] {
				test.Fatalf("facility %q appeared twice", item.ID)
			}
			seen[item.ID] = true
		}
		if page.Next == "" {
			break
		}
		query.Set("after", page.Next)
		if pages == 1 {
			delete(unchanged, firstDeleted)
			delete(unchanged, lastDeleted)
			check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
				for _, identifier := range []string{firstDeleted, lastDeleted} {
					if err := tables.Facilities.Delete(ctx, tx, identifier); err != nil {
						return err
					}
				}
				for _, row := range [][2]string{{"before", "A Parking"}, {"after", "Z Parking"}, {"also-after", "Z Parking"}} {
					if err := putFacility(test, deps, tx, row[0], row[1], "garage", 0); err != nil {
						return err
					}
				}
				return nil
			})
		}
	}
	for identifier := range unchanged {
		if !seen[identifier] {
			test.Errorf("unchanged facility %q was skipped", identifier)
		}
	}
	if len(seen) != 1001 || !seen[firstDeleted] || !seen["after"] || !seen["also-after"] || seen["before"] || seen[lastDeleted] || seen["curb"] || seen["porto"] {
		test.Fatalf("unexpected page membership across %d pages and %d facilities", pages, len(seen))
	}
	test.Logf("%d pages, %d distinct facilities, and a matching total on every page", pages, len(seen))
}

// TestFacilityListSortsAndRejectsBadPageRequests checks the descending order and page parameter errors.
func TestFacilityListSortsAndRejectsBadPageRequests(test *testing.T) {
	deps := check.Dependencies(storetest.New(test))
	check.Zone(test, deps, "lisbon")
	check.Transaction(test, deps.Store, "lisbon", func(tx platform.Tx) error {
		for index, identifier := range []string{"a", "b", "c"} {
			if err := putFacility(test, deps, tx, identifier, "Parking", "garage", time.Duration(index/2)*time.Second); err != nil {
				return err
			}
		}
		return nil
	})
	service := check.Start(test, deps, listfacilities.NewService)
	get := func(query string) (int, string, factory.ListPage[listfacilities.Output]) {
		response := check.Request(test.Context(), service, http.MethodGet, facilitiesRoute+"?"+query, "officer", "")
		if response.Code != http.StatusOK {
			return response.Code, response.Body.String(), factory.ListPage[listfacilities.Output]{}
		}
		return response.Code, response.Body.String(), check.Decode[factory.ListPage[listfacilities.Output]](test, response)
	}
	status, body, first := get("sort=newest&size=1")
	if status != http.StatusOK || len(first.Items) != 1 || first.Items[0].ID != "c" || first.Next == "" {
		test.Fatalf("first newest page: %d %s", status, body)
	}
	status, body, second := get("sort=newest&size=2&after=" + url.QueryEscape(first.Next))
	if status != http.StatusOK || len(second.Items) != 2 || second.Items[0].ID != "b" || second.Items[1].ID != "a" || second.Next != "" {
		test.Fatalf("last newest page: %d %s", status, body)
	}
	status, body, empty := get("kind=curb")
	if status != http.StatusOK || empty.Items == nil || len(empty.Items) != 0 || empty.Total == nil || *empty.Total != 0 {
		test.Fatalf("empty page: %d %s", status, body)
	}
	for _, invalid := range []string{"after=not-a-cursor!", "after=", "after=" + url.QueryEscape(first.Next), "sort=unknown", "size=0", "size=201", "size=ten", "size=1&size=2"} {
		field, _, _ := strings.Cut(invalid, "=")
		status, body, _ := get(invalid)
		if status != http.StatusBadRequest || !strings.Contains(body, field) {
			test.Errorf("%s returned %d %s", invalid, status, body)
		}
	}
}

func putFacility(test *testing.T, deps platform.Dependencies, tx platform.Tx, identifier string, name string, kind string, offset time.Duration) error {
	test.Helper()
	row := tables.Facility{ID: identifier, ZoneID: "central", Name: name, Kind: kind}
	row.UpdatedAt.Time, row.UpdatedAt.Valid = deps.Clock.Now().Add(offset), true
	_, err := tables.Facilities.Put(test.Context(), tx, row, platform.Absent)
	return err
}
