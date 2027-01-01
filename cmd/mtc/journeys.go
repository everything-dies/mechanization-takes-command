package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/everything-dies/mechanization-takes-command/internal/journey"
)

type journeyOutput struct {
	Journeys []journey.Journey `json:"journeys"`
	Report   journey.Report    `json:"report"`
}

func buildJourneyReport(root, featuresDir string) (journey.Report, []journey.Journey, error) {
	js, err := journey.LoadAll(root)
	if err != nil {
		return journey.Report{}, nil, err
	}
	if js == nil {
		js = []journey.Journey{}
		return journey.Audit(js, journey.Snapshot{}), js, nil
	}
	policy, err := loadClassPolicy(root)
	if err != nil {
		return journey.Report{}, nil, err
	}
	if !filepath.IsAbs(featuresDir) {
		featuresDir = filepath.Join(root, featuresDir)
	}
	entries, err := os.ReadDir(featuresDir)
	if err != nil {
		return journey.Report{}, nil, err
	}
	catalog, err := readSinkCatalog(root)
	if err != nil {
		return journey.Report{}, nil, err
	}
	snap := journey.Snapshot{Features: map[string]journey.FeatureInfo{}, RestrictedClasses: policy.Restricted}
	if catalog != nil {
		snap.Sinks = map[string]journey.SinkInfo{}
		for name, sink := range catalog {
			snap.Sinks[name] = journey.SinkInfo{Name: name, Type: sink.Type, Topics: sink.Topics}
		}
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		path := filepath.Join(featuresDir, entry.Name(), "feature.json")
		raw, readErr := os.ReadFile(filepath.Clean(path))
		if errors.Is(readErr, os.ErrNotExist) {
			continue
		}
		if readErr != nil {
			return journey.Report{}, nil, readErr
		}
		var f Feature
		if err = json.Unmarshal(raw, &f); err != nil {
			return journey.Report{}, nil, fmt.Errorf("%s: %w", path, err)
		}
		if f.Kind == "" {
			f.Kind = "http"
		}
		allowed, err := policy.allowed(&f)
		if err != nil {
			return journey.Report{}, nil, fmt.Errorf("%s: %w", path, err)
		}
		sourcePath, err := filepath.Rel(root, path)
		if err != nil {
			return journey.Report{}, nil, err
		}
		info := journey.FeatureInfo{Name: entry.Name(), Kind: f.Kind, SourceFile: filepath.ToSlash(sourcePath), PublishedTopics: map[string][]string{}, AllowedClasses: allowed, Access: f.Access}
		if f.Kind == "consumer" || f.Kind == "projection" {
			info.ConsumedTopic = f.Topic
		}
		for topic, sinks := range f.Publish {
			info.PublishedTopics[topic] = append([]string{}, sinks...)
		}
		snap.Features[entry.Name()] = info
	}
	return journey.Audit(js, snap), js, nil
}

func writeJourneysJSON(w io.Writer, journeys []journey.Journey, report journey.Report) error {
	if journeys == nil {
		journeys = []journey.Journey{}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(journeyOutput{journeys, report})
}
func writeJourneyAuditText(w io.Writer, report journey.Report) error {
	for _, d := range report.Diagnostics {
		if _, err := fmt.Fprintf(w, "%s %s %s@%s: %s\n", d.Severity, d.Code, d.JourneyID, d.Version, d.Message); err != nil {
			return err
		}
	}
	return nil
}
func journeyAuditFails(report journey.Report, failOn string) (bool, error) {
	ranks := map[string]int{"INFO": 1, "WARN": 2, "ERROR": 3}
	if failOn == "" {
		return false, nil
	}
	if ranks[failOn] == 0 {
		return false, fmt.Errorf("invalid journey severity %q", failOn)
	}
	for _, d := range report.Diagnostics {
		if ranks[d.Severity] >= ranks[failOn] {
			return true, nil
		}
	}
	return false, nil
}
func loadJourneySnapshot(path string) ([]journey.Journey, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return journey.LoadAll(path)
	}
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var output journeyOutput
	err = json.NewDecoder(f).Decode(&output)
	return output.Journeys, err
}
func runJourneyDiff(args []string, format, failOn string, out io.Writer) (int, error) {
	if len(args) != 2 {
		return 0, errors.New("journey-diff requires <base> <head>")
	}
	base, err := loadJourneySnapshot(args[0])
	if err != nil {
		return 0, err
	}
	head, err := loadJourneySnapshot(args[1])
	if err != nil {
		return 0, err
	}
	diff := journey.Diff(base, head)
	failed, err := journeyAuditFails(journey.Report{Diagnostics: diff.Diagnostics}, failOn)
	if err != nil {
		return 0, err
	}
	switch format {
	case "json":
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		err = enc.Encode(diff)
	case "md":
		_, err = fmt.Fprint(out, "# Journey diff\n\n")
		if err == nil {
			for _, group := range []struct {
				label string
				refs  []journey.JourneyRef
			}{{"Added", diff.Added}, {"Removed", diff.Removed}, {"Metadata changed", diff.MetadataChanges}} {
				for _, ref := range group.refs {
					if _, err = fmt.Fprintf(out, "- %s: %s@%s\n", group.label, ref.ID, ref.Version); err != nil {
						break
					}
				}
				if err != nil {
					break
				}
			}
		}
		if err == nil {
			err = writeJourneyAuditText(out, journey.Report{Diagnostics: diff.Diagnostics})
		}
	default:
		return 0, fmt.Errorf("invalid diff format %q", format)
	}
	if err != nil {
		return 0, err
	}
	if failed {
		return 2, nil
	}
	return 0, nil
}
func runJourneyManual(root, role string, out io.Writer) error {
	js, err := journey.LoadAll(root)
	if err != nil {
		return err
	}
	slices.SortFunc(js, func(a, b journey.Journey) int {
		if a.ID != b.ID {
			if a.ID < b.ID {
				return -1
			}
			return 1
		}
		if a.Version < b.Version {
			return -1
		}
		if a.Version > b.Version {
			return 1
		}
		return 0
	})
	for _, j := range js {
		if _, err := io.WriteString(out, journey.RenderManual(j, role, nil)+"\n"); err != nil {
			return err
		}
	}
	return nil
}

func runJourneyTLA(root, outDir string, out io.Writer) error {
	js, err := journey.LoadAll(root)
	if err != nil {
		return err
	}
	if len(js) == 0 {
		return nil
	}
	slices.SortFunc(js, func(a, b journey.Journey) int {
		if a.ID != b.ID {
			if a.ID < b.ID {
				return -1
			}
			return 1
		}
		if a.Version < b.Version {
			return -1
		}
		if a.Version > b.Version {
			return 1
		}
		return 0
	})

	if outDir == "" {
		for i, j := range js {
			if i > 0 {
				if _, err := io.WriteString(out, "\n"); err != nil {
					return err
				}
			}
			spec := journey.RenderTLA(j)
			if _, err := io.WriteString(out, spec.TLA); err != nil {
				return err
			}
		}
		return nil
	}

	if err := os.MkdirAll(outDir, 0750); err != nil {
		return err
	}
	for _, j := range js {
		spec := journey.RenderTLA(j)
		tlaPath := filepath.Join(outDir, spec.Module+".tla")
		if err := os.WriteFile(tlaPath, []byte(spec.TLA), 0600); err != nil {
			return err
		}
		cfgPath := filepath.Join(outDir, spec.Module+".cfg")
		if err := os.WriteFile(cfgPath, []byte(spec.CFG), 0600); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "%s\n%s\n", filepath.ToSlash(tlaPath), filepath.ToSlash(cfgPath))
	}
	return nil
}
