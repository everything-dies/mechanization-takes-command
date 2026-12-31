package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/internal/journey"
)

type AnatomyTableChange struct {
	ID             string `json:"id"`
	BaseHeat       int    `json:"baseHeat"`
	HeadHeat       int    `json:"headHeat"`
	BaseWriters    int    `json:"baseWriters"`
	HeadWriters    int    `json:"headWriters"`
	BaseReaders    int    `json:"baseReaders"`
	HeadReaders    int    `json:"headReaders"`
	RLSChanged     bool   `json:"rlsChanged"`
	GuardedChanged bool   `json:"guardedChanged"`
}
type AnatomyFeatureChange struct {
	ID            string        `json:"id"`
	BaseKind      string        `json:"baseKind"`
	HeadKind      string        `json:"headKind"`
	BaseWork      string        `json:"baseWork"`
	HeadWork      string        `json:"headWork"`
	BaseIsolation string        `json:"baseIsolation"`
	HeadIsolation string        `json:"headIsolation"`
	BaseGuard     *AnatomyGuard `json:"baseGuard"`
	HeadGuard     *AnatomyGuard `json:"headGuard"`
}
type AnatomyDiffEdge struct {
	AnatomyEdge
	CrossDomain bool `json:"crossDomain"`
}
type AnatomyDiff struct {
	Journeys        *journey.DiffReport `json:"journeys,omitempty"`
	BaseService     string              `json:"baseService"`
	HeadService     string              `json:"headService"`
	BaseFingerprint string              `json:"baseFingerprint"`
	HeadFingerprint string              `json:"headFingerprint"`
	Tables          struct {
		Added   []AnatomyTable       `json:"added"`
		Removed []AnatomyTable       `json:"removed"`
		Changed []AnatomyTableChange `json:"changed"`
	} `json:"tables"`
	Features struct {
		Added   []AnatomyFeature       `json:"added"`
		Removed []AnatomyFeature       `json:"removed"`
		Changed []AnatomyFeatureChange `json:"changed"`
	} `json:"features"`
	Endpoints struct {
		Added   []string `json:"added"`
		Removed []string `json:"removed"`
	} `json:"endpoints"`
	Edges struct {
		Added   []AnatomyDiffEdge `json:"added"`
		Removed []AnatomyDiffEdge `json:"removed"`
	} `json:"edges"`
	TrustedBase struct {
		Added   []TrustedBaseEntry `json:"added"`
		Removed []TrustedBaseEntry `json:"removed"`
	} `json:"trustedBase"`
	Findings struct {
		Added    []AnatomyFinding `json:"added"`
		Resolved []AnatomyFinding `json:"resolved"`
	} `json:"findings"`
	Summary struct {
		TablesDelta    int            `json:"tablesDelta"`
		FeaturesDelta  int            `json:"featuresDelta"`
		EndpointsDelta int            `json:"endpointsDelta"`
		EdgesDelta     int            `json:"edgesDelta"`
		FindingsDelta  int            `json:"findingsDelta"`
		NewBySeverity  map[string]int `json:"newBySeverity"`
	} `json:"summary"`
}

var anatomyScript = regexp.MustCompile(`(?s)<script\b[^>]*\bid="mtc-anatomy-data"[^>]*>(.*?)</script\s*>`)

func loadAnatomySnapshot(path string) (AnatomyModel, error) {
	var model AnatomyModel
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return model, err
	}
	raw = bytes.TrimSpace(raw)
	if !bytes.HasPrefix(raw, []byte("{")) {
		match := anatomyScript.FindSubmatch(raw)
		if match == nil {
			return model, fmt.Errorf("%s: anatomy data script not found", path)
		}
		raw = match[1]
	}
	if err := json.Unmarshal(raw, &model); err != nil {
		return model, fmt.Errorf("%s: %w", path, err)
	}
	return model, nil
}

func loadAnatomyTraces(spec string) ([]AnatomySampleTrace, error) {
	var traces []AnatomySampleTrace
	for _, item := range strings.Split(spec, ",") {
		label, path, found := strings.Cut(item, "=")
		if !found {
			path = label
			label = filepath.Base(path)
		}
		if label == "" || path == "" {
			return nil, fmt.Errorf("invalid trace specification %q", item)
		}
		raw, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return nil, err
		}
		if !json.Valid(raw) {
			return nil, fmt.Errorf("%s: invalid JSON", path)
		}
		traces = append(traces, AnatomySampleTrace{Label: label, OTLP: raw})
	}
	return traces, nil
}

func indexed[T any](items []T, key func(T) string) map[string]T {
	m := make(map[string]T, len(items))
	for _, item := range items {
		m[key(item)] = item
	}
	return m
}
func keys[T any](m map[string]T) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
func encoded(v any) string { b, _ := json.Marshal(v); return string(b) }
func findingKey(f AnatomyFinding) string {
	f.Targets = slices.Clone(f.Targets)
	slices.Sort(f.Targets)
	return encoded(f)
}
func edgeKey(e AnatomyEdge) string {
	e.Fingerprint = ""
	e.Ops = slices.Clone(e.Ops)
	e.Via = slices.Clone(e.Via)
	slices.Sort(e.Ops)
	slices.Sort(e.Via)
	return encoded(e)
}
func endpoints(m AnatomyModel) map[string]bool {
	out := map[string]bool{}
	for _, f := range m.Features {
		for _, e := range f.Endpoints {
			out[e.Method+" "+e.Path] = true
		}
	}
	return out
}
func domains(m AnatomyModel) map[string]string {
	out := map[string]string{}
	for _, t := range m.Tables {
		out[t.ID] = t.Domain
	}
	for _, f := range m.Features {
		out[f.ID] = f.Domain
	}
	return out
}
func diffEdge(e AnatomyEdge, d map[string]string) AnatomyDiffEdge {
	return AnatomyDiffEdge{AnatomyEdge: e, CrossDomain: d[e.From] != "" && d[e.To] != "" && d[e.From] != d[e.To]}
}

func diffAnatomy(base, head AnatomyModel) AnatomyDiff {
	var d AnatomyDiff
	d.BaseService, d.HeadService, d.BaseFingerprint, d.HeadFingerprint = base.Service, head.Service, base.Fingerprint, head.Fingerprint
	bt, ht := indexed(base.Tables, func(t AnatomyTable) string { return t.ID }), indexed(head.Tables, func(t AnatomyTable) string { return t.ID })
	for _, k := range keys(ht) {
		h := ht[k]
		b, ok := bt[k]
		if !ok {
			d.Tables.Added = append(d.Tables.Added, h)
		} else if !reflect.DeepEqual(b, h) {
			d.Tables.Changed = append(d.Tables.Changed, AnatomyTableChange{ID: k, BaseHeat: b.Heat, HeadHeat: h.Heat, BaseWriters: b.Writers, HeadWriters: h.Writers, BaseReaders: b.Readers, HeadReaders: h.Readers, RLSChanged: b.RLS != h.RLS, GuardedChanged: !slices.Equal(b.Guarded, h.Guarded)})
		}
	}
	for _, k := range keys(bt) {
		if _, ok := ht[k]; !ok {
			d.Tables.Removed = append(d.Tables.Removed, bt[k])
		}
	}
	bf, hf := indexed(base.Features, func(f AnatomyFeature) string { return f.ID }), indexed(head.Features, func(f AnatomyFeature) string { return f.ID })
	for _, k := range keys(hf) {
		h := hf[k]
		b, ok := bf[k]
		if !ok {
			d.Features.Added = append(d.Features.Added, h)
		} else if b.Kind != h.Kind || b.Work != h.Work || b.Isolation != h.Isolation || !reflect.DeepEqual(b.Guard, h.Guard) {
			d.Features.Changed = append(d.Features.Changed, AnatomyFeatureChange{ID: k, BaseKind: b.Kind, HeadKind: h.Kind, BaseWork: b.Work, HeadWork: h.Work, BaseIsolation: b.Isolation, HeadIsolation: h.Isolation, BaseGuard: b.Guard, HeadGuard: h.Guard})
		}
	}
	for _, k := range keys(bf) {
		if _, ok := hf[k]; !ok {
			d.Features.Removed = append(d.Features.Removed, bf[k])
		}
	}
	be, he := endpoints(base), endpoints(head)
	for _, k := range keys(he) {
		if !be[k] {
			d.Endpoints.Added = append(d.Endpoints.Added, k)
		}
	}
	for _, k := range keys(be) {
		if !he[k] {
			d.Endpoints.Removed = append(d.Endpoints.Removed, k)
		}
	}
	bed, hed := indexed(base.Edges, edgeKey), indexed(head.Edges, edgeKey)
	for _, k := range keys(hed) {
		if _, ok := bed[k]; !ok {
			d.Edges.Added = append(d.Edges.Added, diffEdge(hed[k], domains(head)))
		}
	}
	for _, k := range keys(bed) {
		if _, ok := hed[k]; !ok {
			d.Edges.Removed = append(d.Edges.Removed, diffEdge(bed[k], domains(base)))
		}
	}
	baseTrusted, headTrusted := indexed(base.Audit.TrustedBase, func(e TrustedBaseEntry) string { return encoded(e) }), indexed(head.Audit.TrustedBase, func(e TrustedBaseEntry) string { return encoded(e) })
	for _, k := range keys(headTrusted) {
		if _, ok := baseTrusted[k]; !ok {
			d.TrustedBase.Added = append(d.TrustedBase.Added, headTrusted[k])
		}
	}
	for _, k := range keys(baseTrusted) {
		if _, ok := headTrusted[k]; !ok {
			d.TrustedBase.Removed = append(d.TrustedBase.Removed, baseTrusted[k])
		}
	}
	bfind, hfind := indexed(base.Findings, findingKey), indexed(head.Findings, findingKey)
	d.Summary.NewBySeverity = map[string]int{}
	for _, k := range keys(hfind) {
		if _, ok := bfind[k]; !ok {
			f := hfind[k]
			d.Findings.Added = append(d.Findings.Added, f)
			d.Summary.NewBySeverity[f.Severity]++
		}
	}
	for _, k := range keys(bfind) {
		if _, ok := hfind[k]; !ok {
			d.Findings.Resolved = append(d.Findings.Resolved, bfind[k])
		}
	}
	if len(base.Journeys) > 0 || len(head.Journeys) > 0 {
		jd := journey.Diff(base.Journeys, head.Journeys)
		d.Journeys = &jd
		for _, diagnostic := range jd.Diagnostics {
			if diagnostic.Severity == "ERROR" {
				d.Summary.NewBySeverity["HIGH"]++
			}
		}
	}
	d.Summary.TablesDelta = len(head.Tables) - len(base.Tables)
	d.Summary.FeaturesDelta = len(head.Features) - len(base.Features)
	d.Summary.EndpointsDelta = len(he) - len(be)
	d.Summary.EdgesDelta = len(head.Edges) - len(base.Edges)
	d.Summary.FindingsDelta = len(head.Findings) - len(base.Findings)
	return d
}

func exceedsFailThreshold(diff AnatomyDiff, threshold string) ([]AnatomyFinding, error) {
	ranks := map[string]int{"CRITICAL": 4, "HIGH": 3, "MEDIUM": 2, "INFO": 1}
	if threshold == "" {
		return nil, nil
	}
	rank, ok := ranks[threshold]
	if !ok {
		return nil, fmt.Errorf("invalid finding severity %q", threshold)
	}
	var out []AnatomyFinding
	for _, f := range diff.Findings.Added {
		if ranks[f.Severity] >= rank {
			out = append(out, f)
		}
	}
	if diff.Journeys != nil && rank <= ranks["HIGH"] {
		for _, diagnostic := range diff.Journeys.Diagnostics {
			if diagnostic.Severity == "ERROR" {
				out = append(out, AnatomyFinding{Category: "journey", Severity: "HIGH", Code: diagnostic.Code, Title: diagnostic.JourneyID + "@" + diagnostic.Version + ": " + diagnostic.Code, Detail: diagnostic.Message, Targets: []string{}})
			}
		}
	}
	return out, nil
}
func writeAnatomyDiffJSON(w io.Writer, diff AnatomyDiff) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(diff)
}
func writeAnatomyDiffMarkdown(w io.Writer, d AnatomyDiff) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Anatomy diff\n\n%s (`%s`) → %s (`%s`)\n\n| Inventory | Delta |\n| --- | ---: |\n| Tables | %+d |\n| Features | %+d |\n| Endpoints | %+d |\n| Edges | %+d |\n| Findings | %+d |\n", d.BaseService, d.BaseFingerprint, d.HeadService, d.HeadFingerprint, d.Summary.TablesDelta, d.Summary.FeaturesDelta, d.Summary.EndpointsDelta, d.Summary.EdgesDelta, d.Summary.FindingsDelta)
	for _, section := range []struct {
		name     string
		findings []AnatomyFinding
	}{{"New findings", d.Findings.Added}, {"Resolved findings", d.Findings.Resolved}} {
		fmt.Fprintf(&b, "\n## %s\n\n", section.name)
		if len(section.findings) == 0 {
			b.WriteString("None.\n")
		}
		for _, f := range section.findings {
			fmt.Fprintf(&b, "- **[%s] %s** (`%s`): %s", f.Severity, f.Title, f.Code, f.Detail)
			if len(f.Targets) > 0 {
				fmt.Fprintf(&b, " — %s", strings.Join(f.Targets, ", "))
			}
			b.WriteByte('\n')
		}
	}
	if len(d.TrustedBase.Added)+len(d.TrustedBase.Removed) > 0 {
		b.WriteString("\n## Trusted base / escape hatches\n\n")
		for _, section := range []struct {
			name    string
			entries []TrustedBaseEntry
		}{{"Added", d.TrustedBase.Added}, {"Removed", d.TrustedBase.Removed}} {
			for _, entry := range section.entries {
				fmt.Fprintf(&b, "- %s: [%s] %s (`%s:%d`): %s\n", section.name, entry.Severity, entry.Category, entry.File, entry.Line, entry.Detail)
			}
		}
	}
	if j := d.Journeys; j != nil && len(j.Added)+len(j.Removed)+len(j.MetadataChanges)+len(j.Diagnostics) > 0 {
		b.WriteString("\n## Journeys\n\n")
		for _, group := range []struct {
			label string
			refs  []journey.JourneyRef
		}{{"Added", j.Added}, {"Removed", j.Removed}, {"Metadata changed", j.MetadataChanges}} {
			for _, ref := range group.refs {
				fmt.Fprintf(&b, "- %s: `%s@%s`\n", group.label, ref.ID, ref.Version)
			}
		}
		for _, diagnostic := range j.Diagnostics {
			fmt.Fprintf(&b, "- **[%s] %s** (`%s@%s`): %s\n", diagnostic.Severity, diagnostic.Code, diagnostic.JourneyID, diagnostic.Version, diagnostic.Message)
		}
	}
	b.WriteString("\n## Table heat changes\n\n")
	changes := slices.Clone(d.Tables.Changed)
	slices.SortFunc(changes, func(a, b AnatomyTableChange) int {
		if a.HeadHeat != b.HeadHeat {
			return b.HeadHeat - a.HeadHeat
		}
		return strings.Compare(a.ID, b.ID)
	})
	if len(changes) == 0 {
		b.WriteString("None.\n")
	}
	for _, t := range changes {
		fmt.Fprintf(&b, "- `%s`: %d → %d (%+d)\n", t.ID, t.BaseHeat, t.HeadHeat, t.HeadHeat-t.BaseHeat)
	}
	for _, section := range []struct {
		name   string
		values []string
	}{{"Added endpoints", d.Endpoints.Added}, {"Removed endpoints", d.Endpoints.Removed}} {
		fmt.Fprintf(&b, "\n## %s\n\n", section.name)
		if len(section.values) == 0 {
			b.WriteString("None.\n")
		}
		for _, v := range section.values {
			fmt.Fprintf(&b, "- `%s`\n", v)
		}
	}
	b.WriteString("\n## New cross-domain and write edges\n\n")
	count := 0
	for _, e := range d.Edges.Added {
		if e.CrossDomain || maskFromOps(e.Ops).isMutating() {
			fmt.Fprintf(&b, "- `%s` → `%s` (%s; %s)\n", e.From, e.To, e.Kind, strings.Join(e.Ops, ", "))
			count++
		}
	}
	if count == 0 {
		b.WriteString("None.\n")
	}
	_, err := io.WriteString(w, b.String())
	return err
}
func runAnatomyDiff(args []string, format, threshold string, w io.Writer) (int, error) {
	if len(args) != 2 {
		return 0, errors.New("anatomy-diff requires <base> <head>")
	}
	if format != "md" && format != "json" {
		return 0, fmt.Errorf("invalid diff format %q", format)
	}
	if _, err := exceedsFailThreshold(AnatomyDiff{}, threshold); err != nil {
		return 0, err
	}
	base, err := loadAnatomySnapshot(args[0])
	if err != nil {
		return 0, err
	}
	head, err := loadAnatomySnapshot(args[1])
	if err != nil {
		return 0, err
	}
	d := diffAnatomy(base, head)
	findings, err := exceedsFailThreshold(d, threshold)
	if err != nil {
		return 0, err
	}
	if format == "json" {
		err = writeAnatomyDiffJSON(w, d)
	} else {
		err = writeAnatomyDiffMarkdown(w, d)
	}
	if err != nil {
		return 0, err
	}
	if len(findings) > 0 {
		return 2, nil
	}
	return 0, nil
}
