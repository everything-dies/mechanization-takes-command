package journey

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"unicode"
)

type TLASpec struct {
	Module string
	TLA    string
	CFG    string
}

func RenderTLA(j Journey) TLASpec {
	module := "Journey" + pascalTLA(j.ID) + "V" + pascalTLA(j.Version)

	active := make([]string, 0, len(j.Steps))
	for _, s := range j.Steps {
		active = append(active, s.ID)
	}
	sort.Strings(active)

	terminals := make([]string, 0, len(j.Terminals))
	for t := range j.Terminals {
		terminals = append(terminals, t)
	}
	sort.Strings(terminals)

	var tla bytes.Buffer
	fmt.Fprintf(&tla, "---- MODULE %s ----\n", module)
	tla.WriteString("EXTENDS Naturals\n\n")
	tla.WriteString("VARIABLES step\n")
	tla.WriteString("vars == <<step>>\n\n")

	tla.WriteString("Active == {" + setOf(active) + "}\n")
	tla.WriteString("Terminals == {" + setOf(terminals) + "}\n")
	tla.WriteString("States == Active \\cup Terminals\n\n")

	fmt.Fprintf(&tla, "Init == step = %q\n\n", j.Initial)

	// Deterministic sorting of all steps, exits and combinations
	// We want a StepTransitions disjunction for every sorted (step.ID, exit.To)
	type transition struct {
		from string
		to   string
	}
	seen := make(map[transition]bool)
	var transitions []transition

	// Must iterate steps stably to keep transitions deterministically sorted
	// We can sort steps again just in case Steps in JSON isn't stably ordered
	sortedSteps := make([]Step, len(j.Steps))
	copy(sortedSteps, j.Steps)
	sort.Slice(sortedSteps, func(i, k int) bool {
		return sortedSteps[i].ID < sortedSteps[k].ID
	})

	for _, s := range sortedSteps {
		// exits could contain duplicates, sort them too deterministically
		sortedExits := make([]Exit, len(s.Exits))
		copy(sortedExits, s.Exits)
		sort.Slice(sortedExits, func(i, k int) bool {
			if sortedExits[i].Via == sortedExits[k].Via {
				if sortedExits[i].Outcome == sortedExits[k].Outcome {
					return sortedExits[i].To < sortedExits[k].To
				}
				return sortedExits[i].Outcome < sortedExits[k].Outcome
			}
			return sortedExits[i].Via < sortedExits[k].Via
		})

		for _, ex := range sortedExits {
			t := transition{s.ID, ex.To}
			if !seen[t] {
				seen[t] = true
				transitions = append(transitions, t)
			}
		}
	}

	transitionLines := make([]string, 0, len(transitions))
	for _, t := range transitions {
		transitionLines = append(transitionLines, fmt.Sprintf("(step = %q /\\ step' = %q)", t.from, t.to))
	}

	if len(transitionLines) > 0 {
		tla.WriteString("StepTransitions ==\n")
		for i, line := range transitionLines {
			prefix := "    \\/"
			if i == 0 {
				prefix = "      "
			}
			fmt.Fprintf(&tla, "%s %s\n", prefix, line)
		}
	} else {
		tla.WriteString("StepTransitions == FALSE\n")
	}

	tla.WriteString("\nTerminalStutter == step \\in Terminals /\\ UNCHANGED step\n\n")
	tla.WriteString("Next == StepTransitions \\/ TerminalStutter\n\n")

	tla.WriteString("TypeOK == step \\in States\n")
	tla.WriteString("TerminalAbsorbing == [][step \\in Terminals => step' = step]_vars\n")
	tla.WriteString("Spec == Init /\\ [][Next]_vars /\\ WF_vars(StepTransitions)\n")
	tla.WriteString("EventuallyTerminal == <>(step \\in Terminals)\n\n")
	tla.WriteString("====\n")

	var cfg bytes.Buffer
	cfg.WriteString("SPECIFICATION Spec\n")
	cfg.WriteString("INVARIANT TypeOK\n")
	cfg.WriteString("PROPERTY TerminalAbsorbing\n")

	return TLASpec{
		Module: module,
		TLA:    tla.String(),
		CFG:    cfg.String(),
	}
}

func pascalTLA(s string) string {
	var b strings.Builder
	upper := true
	for _, c := range s {
		if !unicode.IsLetter(c) && !unicode.IsDigit(c) {
			upper = true
			continue
		}
		if upper {
			b.WriteRune(unicode.ToUpper(c))
			upper = false
		} else {
			b.WriteRune(c)
		}
	}
	return b.String()
}

func setOf(items []string) string {
	if len(items) == 0 {
		return ""
	}
	var quoted []string
	for _, c := range items {
		quoted = append(quoted, fmt.Sprintf("%q", c))
	}
	return strings.Join(quoted, ", ")
}
