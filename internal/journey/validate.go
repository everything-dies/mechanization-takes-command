package journey

import (
	"fmt"
	"sort"
	"strings"
)

type Diagnostic struct {
	Code       string `json:"code"`
	Severity   string `json:"severity"`
	JourneyID  string `json:"journeyId"`
	Version    string `json:"version"`
	SourcePath string `json:"sourcePath"`
	Step       string `json:"step"`
	Binding    string `json:"binding"`
	Message    string `json:"message"`
	Remedy     string `json:"remedy"`
}
type Edge struct {
	Step       string     `json:"step"`
	Exit       Exit       `json:"exit"`
	Confidence Confidence `json:"confidence"`
}
type JourneyReport struct {
	JourneyID string `json:"journeyId"`
	Version   string `json:"version"`
	Edges     []Edge `json:"edges"`
}
type Report struct {
	Journeys    []JourneyReport `json:"journeys"`
	Diagnostics []Diagnostic    `json:"diagnostics"`
}

func contains(items []string, value string) bool {
	for _, item := range items {
		if item == value {
			return true
		}
	}
	return false
}
func sortDiagnostics(ds []Diagnostic) {
	sort.SliceStable(ds, func(i, k int) bool {
		a, b := ds[i], ds[k]
		if a.JourneyID != b.JourneyID {
			return a.JourneyID < b.JourneyID
		}
		if a.Version != b.Version {
			return a.Version < b.Version
		}
		if a.Code != b.Code {
			return a.Code < b.Code
		}
		if a.Message != b.Message {
			return a.Message < b.Message
		}
		if a.Step != b.Step {
			return a.Step < b.Step
		}
		return a.Binding < b.Binding
	})
}

func Audit(journeys []Journey, snap Snapshot) Report {
	var report Report
	for _, j := range journeys {
		jr := JourneyReport{JourneyID: j.ID, Version: j.Version}
		add := func(code, severity, step, binding, message, remedy string) {
			report.Diagnostics = append(report.Diagnostics, Diagnostic{Code: code, Severity: severity, JourneyID: j.ID, Version: j.Version, SourcePath: j.SourcePath, Step: step, Binding: binding, Message: message, Remedy: remedy})
		}
		steps := map[string]Step{}
		for _, s := range j.Steps {
			steps[s.ID] = s
		}
		reachable := map[string]bool{}
		var visit func(string)
		visit = func(id string) {
			if reachable[id] {
				return
			}
			s, ok := steps[id]
			if !ok {
				return
			}
			reachable[id] = true
			for _, e := range s.Exits {
				visit(e.To)
			}
		}
		visit(j.Initial)
		if _, ok := steps[j.Initial]; !ok {
			add("J001", "ERROR", "", "", fmt.Sprintf("initial step %q does not exist", j.Initial), "")
		}
		unproven := map[string]bool{}
		for _, c := range j.DeliveryClaims {
			if !c.Required {
				continue
			}
			from, okFrom := snap.Features[c.From]
			to, okTo := snap.Features[c.To]
			sinks, published := from.PublishedTopics[c.Topic]
			problem := ""
			switch {
			case !okFrom || !okTo || !published || to.ConsumedTopic != c.Topic:
				problem = "missing delivery path"
			case len(sinks) == 0:
				problem = "unrouted internal topic"
			case len(snap.Sinks) > 0:
				problem = "configured sink does not route topic"
				for _, name := range sinks {
					if sink, ok := snap.Sinks[name]; ok && (sink.Topics == nil || contains(sink.Topics, c.Topic)) {
						problem = ""
						break
					}
				}
			}
			if problem != "" {
				unproven[c.From] = true
				unproven[c.To] = true
				add("J004", "ERROR", "", c.From, fmt.Sprintf("%s: delivery of topic %q from %q (%s) to %q (%s) is unproven", problem, c.Topic, c.From, from.SourceFile, c.To, to.SourceFile), c.Remedy)
			}
		}
		bindingNames := make([]string, 0, len(j.Bindings))
		for name := range j.Bindings {
			bindingNames = append(bindingNames, name)
		}
		sort.Strings(bindingNames)
		invalidBindings := map[string]bool{}
		for _, name := range bindingNames {
			b := j.Bindings[name]
			if !contains([]string{"http", "saga", "consumer", "projection", "schedule", "flow", "external"}, b.Kind) {
				invalidBindings[name] = true
				add("J001", "ERROR", "", name, fmt.Sprintf("binding %q has invalid kind %q", name, b.Kind), "")
			} else if b.Kind != "external" {
				f, ok := snap.Features[name]
				if !ok || f.Kind != b.Kind {
					invalidBindings[name] = true
					add("J001", "ERROR", "", name, fmt.Sprintf("binding %q has no matching %q feature", name, b.Kind), "")
				}
			}
			if b.Kind == "external" && strings.TrimSpace(b.Basis) == "" {
				add("J005", "ERROR", "", name, fmt.Sprintf("external binding %q has no basis", name), "")
			}
		}
		restricted := snap.RestrictedClasses
		if restricted == nil {
			restricted = []string{"restricted", "secret"}
		}
		for _, s := range j.Steps {
			if s.Human && s.Owner == "" {
				add("J002", "ERROR", s.ID, "", fmt.Sprintf("human step %q requires an accountable owner", s.ID), "")
			}
			if s.Owner != "" && !contains(j.Owners, s.Owner) {
				add("J002", "ERROR", s.ID, "", fmt.Sprintf("step %q has an undeclared owner %q", s.ID, s.Owner), "")
			}
			if s.Deadline != "" && !contains(j.Deadlines, s.Deadline) {
				add("J002", "ERROR", s.ID, "", fmt.Sprintf("step %q has an undeclared deadline %q", s.ID, s.Deadline), "")
			}
			if len(s.Exits) == 0 {
				add("J002", "ERROR", s.ID, "", fmt.Sprintf("step %q has no exits", s.ID), "")
			}
			if !reachable[s.ID] {
				add("J002", "ERROR", s.ID, "", fmt.Sprintf("step %q is unreachable", s.ID), "")
			}
			for _, e := range s.Exits {
				confidence := StructurallyChecked
				b, exists := j.Bindings[e.Via]
				f, featureExists := snap.Features[e.Via]
				switch {
				case !exists:
					add("J001", "ERROR", s.ID, e.Via, fmt.Sprintf("step %q references missing binding %q", s.ID, e.Via), "")
					confidence = Declared
				case b.Kind == "external", invalidBindings[e.Via]:
					confidence = Declared
				}
				if featureExists && f.Access != "contextual" {
					for _, cls := range f.AllowedClasses {
						if contains(restricted, cls) {
							add("J005", "ERROR", s.ID, e.Via, fmt.Sprintf("feature %q exposes restricted class %q without contextual access", e.Via, cls), "")
							confidence = Declared
							break
						}
					}
				}
				if _, ok := steps[e.To]; !ok {
					if _, terminal := j.Terminals[e.To]; !terminal {
						add("J001", "ERROR", s.ID, e.Via, fmt.Sprintf("exit from %q has unknown destination %q", s.ID, e.To), "")
						confidence = Declared
					}
				}
				for _, req := range e.Requires {
					if !contains(j.Evidence, req) {
						add("J001", "ERROR", s.ID, e.Via, fmt.Sprintf("exit from %q requires undeclared evidence %q", s.ID, req), "")
						confidence = Declared
					}
				}
				if unproven[e.Via] {
					confidence = Declared
				}
				jr.Edges = append(jr.Edges, Edge{Step: s.ID, Exit: e, Confidence: confidence})
			}
		}
		for _, scenario := range j.Scenarios {
			states := map[string]bool{j.Initial: true}
			for _, outcome := range scenario.Path {
				next := map[string]bool{}
				for state := range states {
					for _, e := range steps[state].Exits {
						if e.Outcome == outcome {
							next[e.To] = true
						}
					}
				}
				states = next
			}
			if !states[scenario.Expect] {
				add("J001", "ERROR", "", "", fmt.Sprintf("scenario %q cannot reach %q", scenario.ID, scenario.Expect), "")
			}
		}
		for _, component := range components(steps) {
			cyclic := len(component) > 1
			members := map[string]bool{}
			for _, id := range component {
				members[id] = true
			}
			outgoing := false
			for _, id := range component {
				for _, e := range steps[id].Exits {
					if e.To == id {
						cyclic = true
					}
					if !members[e.To] {
						outgoing = true
					}
				}
			}
			if cyclic {
				severity, message := "ERROR", "closed nonterminal cycle with no exit or escalation"
				if outgoing {
					severity, message = "INFO", "escapable correction loop — requires behavioral termination test"
				}
				add("J003", severity, component[0], "", fmt.Sprintf("%s: %s", message, strings.Join(component, ", ")), "")
			}
		}
		report.Journeys = append(report.Journeys, jr)
	}
	sort.SliceStable(report.Journeys, func(i, k int) bool {
		a, b := report.Journeys[i], report.Journeys[k]
		if a.JourneyID != b.JourneyID {
			return a.JourneyID < b.JourneyID
		}
		return a.Version < b.Version
	})
	sortDiagnostics(report.Diagnostics)
	return report
}

func components(steps map[string]Step) [][]string {
	ids := make([]string, 0, len(steps))
	for id := range steps {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	index := 0
	indices := map[string]int{}
	low := map[string]int{}
	on := map[string]bool{}
	var stack []string
	var result [][]string
	var visit func(string)
	visit = func(id string) {
		index++
		indices[id] = index
		low[id] = index
		stack = append(stack, id)
		on[id] = true
		neighbors := make([]string, 0, len(steps[id].Exits))
		for _, e := range steps[id].Exits {
			if _, ok := steps[e.To]; ok {
				neighbors = append(neighbors, e.To)
			}
		}
		sort.Strings(neighbors)
		for _, n := range neighbors {
			if indices[n] == 0 {
				visit(n)
				if low[n] < low[id] {
					low[id] = low[n]
				}
			} else if on[n] && indices[n] < low[id] {
				low[id] = indices[n]
			}
		}
		if low[id] == indices[id] {
			var component []string
			for {
				n := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				on[n] = false
				component = append(component, n)
				if n == id {
					break
				}
			}
			sort.Strings(component)
			result = append(result, component)
		}
	}
	for _, id := range ids {
		if indices[id] == 0 {
			visit(id)
		}
	}
	return result
}

type JourneyRef struct {
	ID      string `json:"id"`
	Version string `json:"version"`
}
type DiffReport struct {
	Added           []JourneyRef `json:"added"`
	Removed         []JourneyRef `json:"removed"`
	Diagnostics     []Diagnostic `json:"diagnostics"`
	MetadataChanges []JourneyRef `json:"metadataChanges"`
}

func Diff(base, head []Journey) DiffReport {
	var result DiffReport
	old := map[JourneyRef]Journey{}
	next := map[JourneyRef]Journey{}
	for _, j := range base {
		old[JourneyRef{j.ID, j.Version}] = j
	}
	for _, j := range head {
		next[JourneyRef{j.ID, j.Version}] = j
	}
	for key, j := range old {
		h, ok := next[key]
		if !ok {
			result.Removed = append(result.Removed, key)
			continue
		}
		add := func(message string) {
			result.Diagnostics = append(result.Diagnostics, Diagnostic{Code: "J006", Severity: "ERROR", JourneyID: j.ID, Version: j.Version, SourcePath: h.SourcePath, Message: message})
		}
		for name := range j.Bindings {
			if _, exists := h.Bindings[name]; !exists {
				add(fmt.Sprintf("binding %q was removed", name))
			}
		}
		for name := range j.Terminals {
			if _, exists := h.Terminals[name]; !exists {
				add(fmt.Sprintf("terminal %q was removed", name))
			}
		}
		headSteps := map[string]Step{}
		for _, s := range h.Steps {
			headSteps[s.ID] = s
		}
		for _, s := range j.Steps {
			if nextStep, exists := headSteps[s.ID]; exists {
				if s.Human && !nextStep.Human {
					add(fmt.Sprintf("step %q no longer declares a human handoff", s.ID))
				}
				if s.Owner != "" && nextStep.Owner == "" {
					add(fmt.Sprintf("step %q removed its owner", s.ID))
				}
			}
			for _, e := range s.Exits {
				found := false
				for _, n := range headSteps[s.ID].Exits {
					if e.Via == n.Via && e.Outcome == n.Outcome && e.To == n.To {
						found = true
						for _, req := range e.Requires {
							if !contains(n.Requires, req) {
								add(fmt.Sprintf("exit %q from %q removed evidence requirement %q", e.Outcome, s.ID, req))
							}
						}
						break
					}
				}
				if !found {
					add(fmt.Sprintf("exit %q from %q to %q was removed", e.Outcome, s.ID, e.To))
				}
			}
		}
		if j.Origin != h.Origin || len(j.Owners) < len(h.Owners) || len(j.Deadlines) < len(h.Deadlines) || len(j.Evidence) < len(h.Evidence) {
			result.MetadataChanges = append(result.MetadataChanges, key)
		}
	}
	for key := range next {
		if _, ok := old[key]; !ok {
			result.Added = append(result.Added, key)
		}
	}
	sortRefs := func(refs []JourneyRef) {
		sort.Slice(refs, func(i, k int) bool {
			if refs[i].ID != refs[k].ID {
				return refs[i].ID < refs[k].ID
			}
			return refs[i].Version < refs[k].Version
		})
	}
	sortRefs(result.Added)
	sortRefs(result.Removed)
	sortRefs(result.MetadataChanges)
	sortDiagnostics(result.Diagnostics)
	return result
}
