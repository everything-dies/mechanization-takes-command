package journey

import (
	"math/rand"
	"strings"
	"testing"
)

func TestRenderTLADeterminism(t *testing.T) {
	// 20 runs with shuffled map/terminal
	baseJourney := Journey{
		ID:      "delegated-filing",
		Version: "2.0.0",
		Initial: "start",
		Steps: []Step{
			{ID: "start", Exits: []Exit{{Via: "ok", Outcome: "success", To: "middle"}, {Via: "fail", Outcome: "error", To: "recovery"}}},
			{ID: "middle", Exits: []Exit{{Via: "ok", Outcome: "success", To: "end_success"}}},
			{ID: "recovery", Exits: []Exit{{Via: "retry", Outcome: "success", To: "start"}, {Via: "abort", Outcome: "error", To: "end_error"}}},
		},
		Terminals: map[string]string{
			"end_success": "Success terminal",
			"end_error":   "Error terminal",
		},
	}

	expected := RenderTLA(baseJourney)

	for i := 0; i < 20; i++ {
		j := baseJourney
		// shuffle steps
		rand.Shuffle(len(j.Steps), func(a, b int) {
			j.Steps[a], j.Steps[b] = j.Steps[b], j.Steps[a]
		})
		for k := range j.Steps {
			rand.Shuffle(len(j.Steps[k].Exits), func(a, b int) {
				j.Steps[k].Exits[a], j.Steps[k].Exits[b] = j.Steps[k].Exits[b], j.Steps[k].Exits[a]
			})
		}
		// Create a new map to randomize iteration order
		shuffledTerminals := make(map[string]string)
		for k, v := range j.Terminals {
			shuffledTerminals[k] = v
		}
		j.Terminals = shuffledTerminals

		actual := RenderTLA(j)
		if actual.TLA != expected.TLA {
			t.Fatalf("TLA determinism failed on run %d:\nExpected:\n%s\nActual:\n%s", i, expected.TLA, actual.TLA)
		}
		if actual.CFG != expected.CFG {
			t.Fatalf("CFG determinism failed on run %d", i)
		}
		if actual.Module != "JourneyDelegatedFilingV200" {
			t.Fatalf("Module name failed: %s", actual.Module)
		}
	}
}

func TestRenderTLABFSCheck(t *testing.T) {
	j := Journey{
		ID:      "bfs-check",
		Version: "1.0",
		Initial: "start",
		Steps: []Step{
			{ID: "start", Exits: []Exit{{To: "middle"}, {To: "recovery"}}},
			{ID: "middle", Exits: []Exit{{To: "end_success"}}},
			{ID: "recovery", Exits: []Exit{{To: "start"}, {To: "end_error"}}},
		},
		Terminals: map[string]string{
			"end_success": "success",
			"end_error":   "error",
		},
	}

	spec := RenderTLA(j)
	if !strings.Contains(spec.TLA, "---- MODULE JourneyBfsCheckV10 ----") {
		t.Fatalf("missing module header")
	}
	if !strings.Contains(spec.TLA, "====") {
		t.Fatalf("missing module footer")
	}
	if !strings.Contains(spec.TLA, "\"start\"") {
		t.Fatalf("missing start state")
	}
	if !strings.Contains(spec.TLA, "recovery") {
		t.Fatalf("missing recovery state")
	}

	// BFS check
	states := map[string]bool{}
	for _, s := range j.Steps {
		states[s.ID] = true
	}
	for term := range j.Terminals {
		states[term] = true
	}

	visited := map[string]bool{}
	queue := []string{j.Initial}

	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]

		if visited[curr] {
			continue
		}
		visited[curr] = true

		if !states[curr] {
			t.Fatalf("TypeOK violated: reached state %s which is not in States", curr)
		}

		if _, isTerm := j.Terminals[curr]; isTerm {
			// TerminalAbsorbing check (stutter)
			continue
		}

		// Find transitions
		for _, s := range j.Steps {
			if s.ID == curr {
				for _, ex := range s.Exits {
					if !visited[ex.To] {
						queue = append(queue, ex.To)
					}
				}
			}
		}
	}

	for _, req := range []string{"start", "middle", "recovery", "end_success", "end_error"} {
		if !visited[req] {
			t.Fatalf("state %s not reachable in standard BFS", req)
		}
	}
}
