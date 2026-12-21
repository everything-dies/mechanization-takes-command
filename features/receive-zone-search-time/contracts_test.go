package receivezonesearchtime

import (
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/factory"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

type forecastTx struct {
	platform.Tx
	table, key string
	value      any
	version    int64
}

func (tx *forecastTx) Put(table string, key string, value any, version int64) (int64, error) {
	tx.table, tx.key, tx.value, tx.version = table, key, value, version
	return 1, nil
}

func TestZoneSearchTimeForecast(test *testing.T) {
	event := Event{CityID: "amsterdam", ZoneID: "centrum", ExpectedSec: 42, GeneratedAt: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)}
	tenant, err := Tenant(event)
	if err != nil || tenant != event.CityID {
		test.Fatalf("Tenant = %q, %v", tenant, err)
	}
	tx := &forecastTx{}
	if err := Handle(test.Context(), factory.Env{Tx: tx}, event); err != nil {
		test.Fatal(err)
	}
	if tx.table != "zone-search-time-forecasts" || tx.key != "centrum/2026-12-21T12:00:00Z" || tx.value != event || tx.version != platform.Absent {
		test.Fatalf("unexpected stored forecast: %+v", tx)
	}
}
