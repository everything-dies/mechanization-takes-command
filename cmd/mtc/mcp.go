package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/internal/journey"
)

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mcpResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpError       `json:"error,omitempty"`
}

type mcpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpTool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

func mcpTools() []mcpTool {
	str := map[string]any{"type": "string"}
	severity := map[string]any{"type": "string", "enum": []string{"CRITICAL", "HIGH", "MEDIUM", "INFO"}}
	schema := func(properties map[string]any, required ...string) map[string]any {
		s := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
		if len(required) > 0 {
			s["required"] = required
		}
		return s
	}
	return []mcpTool{
		{"mtc_journeys", "Compiled journeys and audit", schema(map[string]any{"features": str})},
		{"mtc_journey_diff", "Compare journey snapshots", schema(map[string]any{"base": str, "head": str, "failOn": map[string]any{"type": "string", "enum": []string{"INFO", "WARN", "ERROR"}}}, "base", "head")},
		{"mtc_journey_audit", "Static journey audit", schema(map[string]any{"features": str})},
		{"mtc_audit", "Static security, tenancy, isolation, and guardrail report", schema(map[string]any{"features": str})},
		{"mtc_lint_migrations", "Zero-downtime PostgreSQL 17 migration linter", schema(map[string]any{})},
		{"mtc_blast_radius", "Impact graph for a table or feature", schema(map[string]any{"target": str, "hops": map[string]any{"type": "integer", "minimum": 1, "maximum": 2, "default": 1}}, "target")},
		{"mtc_forensics", "Static findings and contention hotspots", schema(map[string]any{"severity": severity, "limit": map[string]any{"type": "integer", "minimum": 0, "default": 10}})},
		{"mtc_slots", "Contract vocabulary slots manifest", schema(map[string]any{"paths": map[string]any{"type": "array", "items": str}})},
		{"mtc_anatomy_diff", "Compare anatomy snapshots", schema(map[string]any{"base": str, "head": str, "failOn": severity}, "base", "head")},
		{"mtc_workspace_snapshot", "Compact deterministic architectural blackboard (routes, tables, satellites, and check gates)", schema(map[string]any{"features": str, "maxFindings": map[string]any{"type": "integer", "minimum": 0, "default": 20}})},
	}
}

func serveMCP(root, featuresDir string, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 4*1024*1024)
	enc := json.NewEncoder(out)
	for scanner.Scan() {
		var req mcpRequest
		if !json.Valid(scanner.Bytes()) {
			if err := enc.Encode(mcpResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &mcpError{-32700, "parse error"}}); err != nil {
				return err
			}
			continue
		}
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil || req.JSONRPC != "2.0" || req.Method == "" {
			if err := enc.Encode(mcpResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &mcpError{-32600, "invalid request"}}); err != nil {
				return err
			}
			continue
		}
		if req.ID == nil {
			continue
		}
		result, rpcErr := mcpDispatch(root, featuresDir, req.Method, req.Params)
		if err := enc.Encode(mcpResponse{JSONRPC: "2.0", ID: req.ID, Result: result, Error: rpcErr}); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func mcpDispatch(root, featuresDir, method string, params json.RawMessage) (any, *mcpError) {
	switch method {
	case "initialize":
		return map[string]any{"protocolVersion": "2024-11-05", "capabilities": map[string]any{"tools": map[string]any{}, "resources": map[string]any{}}, "serverInfo": map[string]string{"name": "mtc", "version": strings.TrimPrefix(cliVersion, "v")}}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return map[string]any{"tools": mcpTools()}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(params, &p); err != nil {
			return mcpToolResult(nil, fmt.Errorf("invalid tool parameters: %w", err)), nil
		}
		result, err := mcpCall(root, featuresDir, p.Name, p.Arguments)
		return mcpToolResult(result, err), nil
	case "resources/list":
		return map[string]any{"resources": []map[string]string{{"uri": "mtc://journeys", "name": "Journeys", "mimeType": "application/json"}, {"uri": "mtc://audit", "name": "Architecture audit", "mimeType": "application/json"}, {"uri": "mtc://forensics", "name": "Static forensics", "mimeType": "application/json"}, {"uri": "mtc://workspace/snapshot", "name": "Workspace blackboard snapshot", "mimeType": "application/json"}}}, nil
	case "resources/read":
		var p struct {
			URI string `json:"uri"`
		}
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &mcpError{-32602, "invalid params"}
		}
		var name string
		switch p.URI {
		case "mtc://journeys":
			name = "mtc_journeys"
		case "mtc://audit":
			name = "mtc_audit"
		case "mtc://forensics":
			name = "mtc_forensics"
		case "mtc://workspace/snapshot":
			name = "mtc_workspace_snapshot"
		default:
			return nil, &mcpError{-32602, "unknown resource"}
		}
		result, err := mcpCall(root, featuresDir, name, nil)
		if err != nil {
			return nil, &mcpError{-32603, err.Error()}
		}
		data, err := json.Marshal(result)
		if err != nil {
			return nil, &mcpError{-32603, err.Error()}
		}
		return map[string]any{"contents": []map[string]string{{"uri": p.URI, "mimeType": "application/json", "text": string(data)}}}, nil
	default:
		return nil, &mcpError{-32601, "method not found"}
	}
}

func mcpToolResult(result any, err error) map[string]any {
	var text string
	if err != nil {
		text = err.Error()
	} else {
		data, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			err = marshalErr
			text = err.Error()
		} else {
			text = string(data)
		}
	}
	return map[string]any{"content": []map[string]string{{"type": "text", "text": text}}, "isError": err != nil}
}

func mcpCall(root, featuresDir, name string, raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	if len(bytes.TrimSpace(raw)) == 0 || bytes.TrimSpace(raw)[0] != '{' {
		return nil, errors.New("arguments must be an object")
	}
	var args struct {
		Features    string   `json:"features"`
		Target      string   `json:"target"`
		Hops        *int     `json:"hops"`
		Severity    string   `json:"severity"`
		Limit       *int     `json:"limit"`
		Paths       []string `json:"paths"`
		Base        string   `json:"base"`
		Head        string   `json:"head"`
		FailOn      string   `json:"failOn"`
		MaxFindings *int     `json:"maxFindings"`
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	var tool *mcpTool
	for _, candidate := range mcpTools() {
		if candidate.Name == name {
			tool = &candidate
			break
		}
	}
	if tool == nil {
		return nil, fmt.Errorf("unknown tool %q", name)
	}
	properties := tool.InputSchema["properties"].(map[string]any)
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		value := fields[key]
		if _, ok := properties[key]; !ok {
			return nil, fmt.Errorf("unknown argument %q", key)
		}
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, fmt.Errorf("argument %q cannot be null", key)
		}
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	switch name {
	case "mtc_workspace_snapshot":
		if args.Features != "" {
			featuresDir = args.Features
		}
		maxFindings := 20
		if args.MaxFindings != nil {
			maxFindings = *args.MaxFindings
		}
		return buildWorkspaceSnapshot(root, featuresDir, maxFindings)
	case "mtc_journeys", "mtc_journey_audit":
		if args.Features != "" {
			featuresDir = args.Features
		}
		report, js, err := buildJourneyReport(root, featuresDir)
		if err != nil {
			return nil, err
		}
		if name == "mtc_journey_audit" {
			return report, nil
		}
		return journeyOutput{js, report}, nil
	case "mtc_audit":
		if args.Features != "" {
			featuresDir = args.Features
		}
		report, _, err := buildAuditReport(root, featuresDir)
		return report, err
	case "mtc_lint_migrations":
		return lintMigrations(root)
	case "mtc_slots":
		if args.Paths == nil {
			args.Paths = []string{featuresDir}
		}
		return slotsManifest(args.Paths)
	case "mtc_journey_diff":
		if args.Base == "" || args.Head == "" {
			return nil, errors.New("base and head are required")
		}
		base, err := loadJourneySnapshot(args.Base)
		if err != nil {
			return nil, err
		}
		head, err := loadJourneySnapshot(args.Head)
		if err != nil {
			return nil, err
		}
		diff := journey.Diff(base, head)
		failed, err := journeyAuditFails(journey.Report{Diagnostics: diff.Diagnostics}, args.FailOn)
		if err != nil {
			return nil, err
		}
		return map[string]any{"diff": diff, "exceeded": failed}, nil
	case "mtc_anatomy_diff":
		if args.Base == "" || args.Head == "" {
			return nil, errors.New("base and head are required")
		}
		base, err := loadAnatomySnapshot(args.Base)
		if err != nil {
			return nil, err
		}
		head, err := loadAnatomySnapshot(args.Head)
		if err != nil {
			return nil, err
		}
		diff := diffAnatomy(base, head)
		exceeded, err := exceedsFailThreshold(diff, args.FailOn)
		if err != nil {
			return nil, err
		}
		var markdown strings.Builder
		if err := writeAnatomyDiffMarkdown(&markdown, diff); err != nil {
			return nil, err
		}
		return map[string]any{"diff": diff, "markdown": markdown.String(), "exceeded": exceeded}, nil
	case "mtc_blast_radius", "mtc_forensics":
		if name == "mtc_blast_radius" && (args.Target == "" || (args.Hops != nil && (*args.Hops < 1 || *args.Hops > 2))) {
			return nil, errors.New("target is required and hops must be 1 or 2")
		}
		if args.Limit != nil && *args.Limit < 0 {
			return nil, errors.New("limit must be nonnegative")
		}
		ranks := map[string]int{"CRITICAL": 4, "HIGH": 3, "MEDIUM": 2, "INFO": 1}
		if args.Severity != "" && ranks[args.Severity] == 0 {
			return nil, fmt.Errorf("invalid severity %q", args.Severity)
		}
		model, err := buildAnatomy(root, featuresDir)
		if err != nil {
			return nil, err
		}
		if name == "mtc_blast_radius" {
			hops := 1
			if args.Hops != nil {
				hops = *args.Hops
			}
			return mcpBlast(model, args.Target, hops)
		}
		findings := []AnatomyFinding{}
		for _, f := range model.Findings {
			if args.Severity == "" || ranks[f.Severity] >= ranks[args.Severity] {
				findings = append(findings, f)
			}
		}
		tables := slices.Clone(model.Tables)
		slices.SortFunc(tables, func(a, b AnatomyTable) int {
			if a.Heat != b.Heat {
				return b.Heat - a.Heat
			}
			return strings.Compare(a.ID, b.ID)
		})
		limit := 10
		if args.Limit != nil {
			limit = *args.Limit
		}
		if limit < len(tables) {
			tables = tables[:limit]
		}
		return map[string]any{"findings": findings, "hotspots": tables}, nil
	}
	return nil, fmt.Errorf("unknown tool %q", name)
}

func mcpBlast(model AnatomyModel, target string, hops int) (any, error) {
	nodes := map[string]any{}
	matches := []string{}
	for _, t := range model.Tables {
		nodes[t.ID] = t
		if t.ID == target || t.Name == target {
			matches = append(matches, t.ID)
		}
	}
	for _, f := range model.Features {
		nodes[f.ID] = f
		if f.ID == target || f.Name == target {
			matches = append(matches, f.ID)
		}
	}
	for _, n := range model.Sinks {
		nodes[n.ID] = n
	}
	for _, n := range model.Services {
		nodes[n.ID] = n
	}
	for _, n := range model.Topics {
		nodes[n.ID] = n
	}
	if len(matches) == 0 {
		return nil, fmt.Errorf("target %q not found", target)
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("target %q is ambiguous; use a node ID", target)
	}
	id := matches[0]
	seen := map[string]bool{id: true}
	frontier := map[string]bool{id: true}
	for range hops {
		next := map[string]bool{}
		for _, e := range model.Edges {
			if frontier[e.From] && !seen[e.To] {
				next[e.To] = true
			}
			if frontier[e.To] && !seen[e.From] {
				next[e.From] = true
			}
		}
		for k := range next {
			seen[k] = true
		}
		frontier = next
	}
	inbound, outbound, edges := []AnatomyEdge{}, []AnatomyEdge{}, []AnatomyEdge{}
	for _, e := range model.Edges {
		if seen[e.From] && seen[e.To] {
			edges = append(edges, e)
			if e.To == id {
				inbound = append(inbound, e)
			}
			if e.From == id {
				outbound = append(outbound, e)
			}
		}
	}
	neighbors := []any{}
	for _, k := range keys(seen) {
		if k != id {
			if node, ok := nodes[k]; ok {
				neighbors = append(neighbors, node)
			} else {
				neighbors = append(neighbors, map[string]string{"id": k})
			}
		}
	}
	findings := []AnatomyFinding{}
	for _, f := range model.Findings {
		for _, t := range f.Targets {
			if seen[t] {
				findings = append(findings, f)
				break
			}
		}
	}
	result := map[string]any{"node": nodes[id], "inbound": inbound, "outbound": outbound, "edges": edges, "neighbors": neighbors, "findings": findings}
	var affected []map[string]any
	for _, j := range model.Journeys {
		bindings := []string{}
		for name := range j.Bindings {
			if seen["f:"+name] {
				bindings = append(bindings, name)
			}
		}
		if len(bindings) == 0 {
			continue
		}
		slices.Sort(bindings)
		steps := []string{}
		for _, step := range j.Steps {
			for _, exit := range step.Exits {
				if slices.Contains(bindings, exit.Via) {
					steps = append(steps, step.ID)
					break
				}
			}
		}
		slices.Sort(steps)
		steps = slices.Compact(steps)
		affected = append(affected, map[string]any{"id": j.ID, "version": j.Version, "sourcePath": j.SourcePath, "bindings": bindings, "steps": steps})
	}
	if len(affected) > 0 {
		result["journeys"] = affected
	}
	return result, nil
}
