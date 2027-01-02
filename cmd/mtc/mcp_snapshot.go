package main

import (
	"errors"
	"io"
	"os"
	"sort"
	"strings"
)

type workspaceSnapshot struct {
	Version      string            `json:"version"`
	Module       string            `json:"module"`
	Satellites   []string          `json:"satellites"`
	Features     []snapshotFeature `json:"features"`
	Tables       []snapshotTable   `json:"tables"`
	Gates        []checkGateResult `json:"gates"`
	Receipt      *checkReceipt     `json:"receipt,omitempty"`
	OpenFindings []snapshotFinding `json:"openFindings"`
}

type snapshotFeature struct {
	Name       string   `json:"name"`
	Kind       string   `json:"kind"`
	Work       string   `json:"work"`
	Scope      string   `json:"scope"`
	RequireMFA bool     `json:"requireMFA"`
	Tables     []string `json:"tables"`
}

type snapshotTable struct {
	Name    string `json:"name"`
	Heat    int    `json:"heat"`
	Writers int    `json:"writers"`
	Readers int    `json:"readers"`
}

type snapshotFinding struct {
	Severity string   `json:"severity"`
	Code     string   `json:"code"`
	Message  string   `json:"message"`
	Targets  []string `json:"targets"`
}

func buildWorkspaceSnapshot(root, featuresDir string, maxFindings int) (workspaceSnapshot, error) {
	if maxFindings < 0 {
		return workspaceSnapshot{}, errors.New("maxFindings must be >= 0")
	}
	snap := workspaceSnapshot{
		Version:      cliVersion,
		Satellites:   []string{},
		Features:     []snapshotFeature{},
		Tables:       []snapshotTable{},
		Gates:        []checkGateResult{},
		OpenFindings: []snapshotFinding{},
	}

	if rootDir, err := os.OpenRoot(root); err == nil {
		if modFile, err := rootDir.Open("go.mod"); err == nil {
			modBytes, _ := io.ReadAll(modFile)
			_ = modFile.Close()
			lines := strings.Split(string(modBytes), "\n")
			for _, line := range lines {
				if strings.HasPrefix(line, "module ") {
					snap.Module = strings.TrimSpace(strings.TrimPrefix(line, "module "))
				}
				for _, sat := range officialSatellites {
					if strings.Contains(line, sat.Module) {
						snap.Satellites = append(snap.Satellites, sat.Name)
					}
				}
			}
		}
		_ = rootDir.Close()
	}
	snap.Satellites = uniqueSorted(snap.Satellites)

	report, err := evaluateCheckGates(root, featuresDir, "ERROR")
	if err == nil {
		snap.Gates = report.Gates
		snap.Receipt = report.Receipt
	}

	anatomy, _ := buildAnatomy(root, featuresDir)

	featureMap := make(map[string]*snapshotFeature)
	for _, f := range anatomy.Features {
		sf := &snapshotFeature{
			Name:       f.Name,
			Kind:       f.Kind,
			Work:       f.Work,
			Scope:      f.Scope,
			RequireMFA: f.RequireMFA,
			Tables:     []string{},
		}
		featureMap[f.Name] = sf
		snap.Features = append(snap.Features, *sf)
	}

	for _, t := range anatomy.Tables {
		st := snapshotTable{
			Name:    t.Name,
			Heat:    t.Heat,
			Writers: t.Writers,
			Readers: t.Readers,
		}
		snap.Tables = append(snap.Tables, st)
	}

	for _, e := range anatomy.Edges {
		if strings.HasPrefix(e.From, "f:") {
			featName := strings.TrimPrefix(e.From, "f:")
			if sf, ok := featureMap[featName]; ok {
				if !strings.HasPrefix(e.To, "e:") && !strings.HasPrefix(e.To, "x:") {
					tableName := e.To
					tableName = strings.TrimPrefix(tableName, "t:")
					sf.Tables = append(sf.Tables, tableName)
				}
			}
		}
	}

	for i := range snap.Features {
		sf := featureMap[snap.Features[i].Name]
		sf.Tables = uniqueSorted(sf.Tables)
		snap.Features[i] = *sf
	}

	sort.Slice(snap.Features, func(i, j int) bool {
		return snap.Features[i].Name < snap.Features[j].Name
	})
	sort.Slice(snap.Tables, func(i, j int) bool {
		return snap.Tables[i].Name < snap.Tables[j].Name
	})

	severityRank := map[string]int{
		"CRITICAL": 4,
		"HIGH":     3,
		"MEDIUM":   2,
		"WARNING":  2,
		"INFO":     1,
	}

	findings := anatomy.Findings
	sort.Slice(findings, func(i, j int) bool {
		rI := severityRank[findings[i].Severity]
		rJ := severityRank[findings[j].Severity]
		if rI != rJ {
			return rI > rJ
		}
		if findings[i].Code != findings[j].Code {
			return findings[i].Code < findings[j].Code
		}
		return findings[i].Title < findings[j].Title
	})

	for i, f := range findings {
		if i >= maxFindings {
			break
		}
		msg := f.Title
		if f.Detail != "" {
			msg += ": " + f.Detail
		}
		sf := snapshotFinding{
			Severity: f.Severity,
			Code:     f.Code,
			Message:  msg,
			Targets:  uniqueSorted(f.Targets),
		}
		snap.OpenFindings = append(snap.OpenFindings, sf)
	}

	return snap, nil
}

func uniqueSorted(strs []string) []string {
	if len(strs) == 0 {
		return []string{}
	}
	sort.Strings(strs)
	var res []string
	res = append(res, strs[0])
	for i := 1; i < len(strs); i++ {
		if strs[i] != strs[i-1] {
			res = append(res, strs[i])
		}
	}
	return res
}
