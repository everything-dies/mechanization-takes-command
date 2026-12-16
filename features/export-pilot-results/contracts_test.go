package exportpilotresults

import (
	"strings"
	"testing"
)

func TestFormatWritesPilotResultsCSV(test *testing.T) {
	download, err := Format(Output{Rows: []Result{{ZoneCode: "A1", Variant: "control", Occupancy: 72, RevenueCents: 5100}}})
	if err != nil {
		test.Fatal(err)
	}
	if download.ContentType != "text/csv; charset=utf-8" || !strings.Contains(string(download.Data), "A1,control,72,5100") {
		test.Fatalf("download = %+v", download)
	}
}
