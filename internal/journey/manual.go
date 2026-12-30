package journey

import (
	"fmt"
	"sort"
	"strings"
)

type CopyPack map[string]map[string]string

func RenderManual(j Journey, role string, copyPack CopyPack) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s (%s)\n\n", j.ID, j.Version)
	for _, s := range j.Steps {
		if role != "" && role != s.Owner {
			continue
		}
		fmt.Fprintf(&b, "## %s\n\n", s.ID)
		if s.Owner != "" {
			fmt.Fprintf(&b, "Owner: %s\n\n", s.Owner)
		}
		if s.Deadline != "" {
			fmt.Fprintf(&b, "Deadline: %s\n\n", s.Deadline)
		}
		if s.Reason != "" {
			fmt.Fprintf(&b, "Reason: %s\n\n", s.Reason)
		}
		if text := copyPack[s.ID][s.Owner]; text != "" {
			fmt.Fprintf(&b, "%s\n\n", text)
		}
		for _, e := range s.Exits {
			binding := j.Bindings[e.Via]
			fmt.Fprintf(&b, "- %s via %s (%s: %s) → %s", e.Outcome, e.Via, binding.Kind, binding.Target, e.To)
			if len(e.Requires) > 0 {
				fmt.Fprintf(&b, "; evidence: %s", strings.Join(e.Requires, ", "))
			}
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	b.WriteString("## Terminals\n\n")
	names := make([]string, 0, len(j.Terminals))
	for name := range j.Terminals {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		fmt.Fprintf(&b, "- %s: %s\n", name, j.Terminals[name])
	}
	return b.String()
}
