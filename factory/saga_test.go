package factory

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
)

func TestRegisterRejectsABrokenGraph(test *testing.T) {
	do := func(context.Context, *struct{}) error { return nil }
	finish := func(context.Context, platform.Tx, string, struct{}) (int, any, error) { return 200, nil, nil }
	cases := map[string][]Step[struct{}]{
		"not a step": {{Name: "a", Do: do}, {Name: "b", After: []string{"c"}, Do: do}},
		"wait for":   {{Name: "a", After: []string{"c"}, Do: do}, {Name: "b", After: []string{"a"}, Do: do}, {Name: "c", After: []string{"b"}, Do: do}},
		"called a":   {{Name: "a", Do: do}, {Name: "a", Do: do}},
		"needs a":    {{Name: "a"}},
	}
	for want, steps := range cases {
		_, err := Register(New(platform.Dependencies{}), Saga[struct{}]{Name: "s", Deadline: time.Second, Steps: steps, Finish: finish})
		if err == nil || !strings.Contains(err.Error(), want) {
			test.Errorf("%q: got %v", want, err)
		}
	}
	_, err := Register(New(platform.Dependencies{}), Saga[int]{Name: "s", Deadline: time.Second,
		Steps: []Step[int]{{Name: "a", Do: func(context.Context, *int) error { return nil }}}, Finish: func(context.Context, platform.Tx, string, int) (int, any, error) { return 200, nil, nil }})
	if err == nil {
		test.Error("a state that is not a struct was accepted")
	}
}
