package factory

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/store"
)

// ListOptions describes a list's allowed sort orders, page sizes and optional count.
type ListOptions struct {
	Sorts map[string][]string
	Sort  string
	Size  int
	Max   int
	Count bool
}

// ListPage holds the visible items, an optional continuation and an optional filtered count.
type ListPage[Item any] struct {
	Items []Item `json:"items"`
	Next  string `json:"next,omitempty"`
	Total *int64 `json:"total,omitempty"`
}

type readList[Input, Output any] func(context.Context, platform.ReadTx, platform.Identity, Input) (Output, error)

// ServeList mounts a list on the HTTP pipeline with a read-only snapshot for its page and count.
func ServeList[Input, Row, Columns, Item any](runtime *Runtime, service *Service, endpoint Endpoint[Input, struct{}, ListPage[Item]],
	table store.Table[Row, Columns], options ListOptions, filter func(platform.Identity, Input) store.Filter[Row], show func(Row) Item,
) error {
	endpoint.ReadOnly = true
	endpoint.Isolation = platform.RepeatableRead
	endpoint.list = func(request *http.Request) (readList[Input, ListPage[Item]], error) {
		query, err := url.ParseQuery(request.URL.RawQuery)
		if err != nil {
			return nil, platform.FieldError{Field: "query", Message: "contains invalid encoding"}
		}
		sort, size, after := options.Sort, options.Size, query.Get("after")
		if query.Has("sort") {
			sort = query.Get("sort")
		}
		orders := options.Sorts[sort]
		if len(orders) == 0 || len(query["sort"]) > 1 {
			return nil, platform.FieldError{Field: "sort", Message: "must name a supported order"}
		}
		if query.Has("size") {
			parsed, sizeError := strconv.Atoi(query.Get("size"))
			if sizeError != nil || parsed < 1 || parsed > options.Max || len(query["size"]) > 1 {
				return nil, platform.FieldError{Field: "size", Message: "must be between 1 and " + strconv.Itoa(options.Max)}
			}
			size = parsed
		}
		if query.Has("after") && (after == "" || len(query["after"]) > 1) {
			return nil, platform.FieldError{Field: "after", Message: "must contain one cursor"}
		}
		read, err := table.PreparePage(sort, orders, after, size)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context, transaction platform.ReadTx, caller platform.Identity, input Input) (ListPage[Item], error) {
			predicate := filter(caller, input)
			rows, next, err := read(ctx, transaction, predicate)
			if err != nil {
				return ListPage[Item]{}, err
			}
			page := ListPage[Item]{Items: make([]Item, 0, len(rows)), Next: next}
			if options.Count {
				total, err := table.Count(ctx, transaction, predicate)
				if err != nil {
					return ListPage[Item]{}, err
				}
				page.Total = &total
			}
			for _, row := range rows {
				page.Items = append(page.Items, show(row))
			}
			return page, nil
		}, nil
	}
	return Serve(runtime, service, endpoint)
}
