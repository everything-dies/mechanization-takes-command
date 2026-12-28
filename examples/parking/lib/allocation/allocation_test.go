package allocation

import (
	"strconv"
	"testing"
)

func TestChooseFixedVectorsAndWeightedShares(test *testing.T) {
	variants := []Variant{{Name: "control", Weight: 1}, {Name: "treatment", Weight: 3}}
	for _, vector := range []struct{ subject, test, want string }{
		{"subject-1", "parking-price", "treatment"},
		{"subject-2", "parking-price", "treatment"},
		{"subject-3", "parking-price", "treatment"},
	} {
		first, err := Choose(vector.subject, vector.test, variants)
		if err != nil || first != vector.want {
			test.Fatalf("Choose(%q, %q) = %q, %v; want %q", vector.subject, vector.test, first, err, vector.want)
		}
		second, err := Choose(vector.subject, vector.test, variants)
		if err != nil || first != second {
			test.Fatalf("assignment changed for subject %q", vector.subject)
		}
	}
	shares := map[string]int{}
	for subject := range 100_000 {
		variant, err := Choose("subject-"+strconv.Itoa(subject), "parking-price", variants)
		if err != nil {
			test.Fatal(err)
		}
		shares[variant]++
	}
	if shares["control"] < 24_750 || shares["control"] > 25_250 || shares["treatment"] < 74_750 || shares["treatment"] > 75_250 {
		test.Fatalf("variant shares outside one percent of weight: %v", shares)
	}
}
