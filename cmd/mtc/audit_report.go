package main

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// AuditReport is the deterministic architectural and security inventory of an mtc service.
type AuditReport struct {
	TrustedBase      []TrustedBaseEntry `json:"trustedBase,omitempty"`
	Features         int                `json:"features"`
	ByKind           map[string]int     `json:"byKind"`
	HTTPByWork       map[string]int     `json:"httpByWork"`
	TenantScoped     int                `json:"tenantScoped"`
	Regional         int                `json:"regional"`
	FanoutTenants    int                `json:"fanoutTenants"`
	Serializable     int                `json:"serializable"`
	Idempotent       int                `json:"idempotent"`
	Cached           int                `json:"cached"`
	Audited          int                `json:"audited"`
	PartnerHMAC      int                `json:"partnerHmac"`
	Tracked          int                `json:"tracked"`
	Replay           int                `json:"replay"`
	MultipartOrRaw   int                `json:"multipartOrRaw"`
	GuardedTables    []string           `json:"guardedTables"`
	ExternalServices []string           `json:"externalServices"`
	OutboxSinks      []string           `json:"outboxSinks"`
	PublishedTopics  []string           `json:"publishedTopics"`
	ASTGuardrails    string             `json:"astGuardrails"`
}

type auditManifest struct {
	Kind       string              `json:"kind"`
	Work       string              `json:"work"`
	Isolation  string              `json:"isolation"`
	Idempotent bool                `json:"idempotent"`
	Cache      json.RawMessage     `json:"cache"`
	Auth       *AuthSettings       `json:"auth"`
	Fanout     string              `json:"fanout"`
	Tracked    json.RawMessage     `json:"tracked"`
	Replay     json.RawMessage     `json:"replay"`
	Calls      map[string]Policy   `json:"calls"`
	Topic      string              `json:"topic"`
	Tenant     *TenantSource       `json:"tenant"`
	Request    *RequestSettings    `json:"request"`
	Scope      string              `json:"scope"`
	Publish    map[string][]string `json:"publish"`
	Audit      AuditDeclaration    `json:"audit"`
	Guard      *Guard              `json:"guard"`
	Completion FlowCompletion      `json:"completion"`
	Files      json.RawMessage     `json:"files"`
}

type auditedFeature struct {
	name    string
	feature auditManifest
}

func loadAuditedFeatures(featuresDir string) ([]auditedFeature, error) {
	entries, err := os.ReadDir(featuresDir)
	if err != nil {
		return nil, err
	}
	var loaded []auditedFeature
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		manifestPath := filepath.Join(featuresDir, entry.Name(), "feature.json")
		raw, readErr := os.ReadFile(filepath.Clean(manifestPath))
		if os.IsNotExist(readErr) {
			continue
		}
		if readErr != nil {
			return nil, readErr
		}
		var feat auditManifest
		if unmarshalErr := json.Unmarshal(raw, &feat); unmarshalErr != nil {
			return nil, fmt.Errorf("%s: %w", manifestPath, unmarshalErr)
		}
		if feat.Kind == "" {
			feat.Kind = "http"
		}
		if feat.Kind == "http" && feat.Work == "" {
			feat.Work = "steps"
		}
		loaded = append(loaded, auditedFeature{name: entry.Name(), feature: feat})
	}
	slices.SortFunc(loaded, func(a, b auditedFeature) int {
		return strings.Compare(a.name, b.name)
	})
	return loaded, nil
}

func buildAuditReport(root, featuresDir string) (AuditReport, []auditedFeature, error) {
	items, err := loadAuditedFeatures(featuresDir)
	if err != nil {
		return AuditReport{}, nil, err
	}
	trustedBase, err := collectTrustedBase(root, featuresDir, items)
	if err != nil {
		return AuditReport{}, nil, err
	}
	sinks, err := readSinkCatalog(root)
	if err != nil {
		return AuditReport{}, nil, err
	}
	report := AuditReport{
		TrustedBase:      trustedBase,
		Features:         len(items),
		ByKind:           map[string]int{},
		HTTPByWork:       map[string]int{},
		GuardedTables:    []string{},
		ExternalServices: []string{},
		OutboxSinks:      []string{},
		PublishedTopics:  []string{},
		ASTGuardrails:    "PASS",
	}
	for _, entry := range trustedBase {
		if entry.Category == "UNSCOPED_ENV_ACCESS" {
			report.ASTGuardrails = "FAIL"
		}
	}
	guardedSet := map[string]struct{}{}
	serviceSet := map[string]struct{}{}
	topicSet := map[string]struct{}{}

	for _, item := range items {
		f := item.feature
		report.ByKind[f.Kind]++
		if f.Kind == "http" {
			report.HTTPByWork[f.Work]++
		}
		switch {
		case f.Tenant != nil && f.Tenant.From == "none":
			report.Regional++
		case f.Kind == "schedule" && f.Scope == "region":
			report.Regional++
		default:
			report.TenantScoped++
		}
		if f.Fanout == "tenants" {
			report.FanoutTenants++
		}
		if f.Isolation == "serializable" {
			report.Serializable++
		}
		if f.Idempotent {
			report.Idempotent++
		}
		if hasJSONValue(f.Cache) {
			report.Cached++
		}
		if strings.TrimSpace(f.Audit.Action) != "" {
			report.Audited++
		}
		if f.Auth != nil && f.Auth.kind() == "hmac" {
			report.PartnerHMAC++
		}
		if hasJSONValue(f.Tracked) {
			report.Tracked++
		}
		if hasJSONValue(f.Replay) {
			report.Replay++
		}
		if f.Request != nil && (f.Request.Format == "multipart" || f.Request.Format == "raw") {
			report.MultipartOrRaw++
		}
		if f.Guard != nil && f.Guard.Row != "" {
			guardedSet[f.Guard.Row] = struct{}{}
		}
		for svc := range f.Calls {
			serviceSet[svc] = struct{}{}
		}
		for topic := range f.Publish {
			topicSet[topic] = struct{}{}
		}
	}

	report.GuardedTables = slices.Sorted(maps.Keys(guardedSet))
	report.ExternalServices = slices.Sorted(maps.Keys(serviceSet))
	report.OutboxSinks = slices.Sorted(maps.Keys(sinks))
	report.PublishedTopics = slices.Sorted(maps.Keys(topicSet))
	return report, items, nil
}

func writeAuditText(w io.Writer, report AuditReport) error {
	var b strings.Builder
	fmt.Fprintf(&b, "mtc architecture & invariant audit\n")
	fmt.Fprintf(&b, "  ast guardrails : %s (direct checks)\n", report.ASTGuardrails)
	fmt.Fprintf(&b, "  total features : %d\n", report.Features)
	fmt.Fprintf(&b, "  by kind        : %s\n", formatCounts(report.ByKind))
	if len(report.HTTPByWork) > 0 {
		fmt.Fprintf(&b, "  http modes     : %s\n", formatCounts(report.HTTPByWork))
	}
	fmt.Fprintf(&b, "  tenancy        : %d tenant-scoped, %d regional (%d tenant-fanout)\n",
		report.TenantScoped, report.Regional, report.FanoutTenants)
	fmt.Fprintf(&b, "  invariants     : %d serializable, %d idempotent, %d cached, %d audited, %d partner-hmac, %d tracked, %d replay, %d multipart/raw\n",
		report.Serializable, report.Idempotent, report.Cached, report.Audited, report.PartnerHMAC, report.Tracked, report.Replay, report.MultipartOrRaw)
	fmt.Fprintf(&b, "  guarded tables : %s\n", formatList(report.GuardedTables))
	fmt.Fprintf(&b, "  outside calls  : %s\n", formatList(report.ExternalServices))
	fmt.Fprintf(&b, "  outbox sinks   : %s\n", formatList(report.OutboxSinks))
	fmt.Fprintf(&b, "  topics         : %s\n", formatList(report.PublishedTopics))
	if len(report.TrustedBase) == 0 {
		b.WriteString("  Trusted Base: 0 escape hatches\n")
	} else {
		fmt.Fprintf(&b, "\nTrusted Base / Escape Hatches (%d)\n", len(report.TrustedBase))
		for _, entry := range report.TrustedBase {
			fmt.Fprintf(&b, "  [%s] %s %s:%d: %s\n", entry.Severity, entry.Category, entry.File, entry.Line, entry.Detail)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func writeTopologyMermaid(w io.Writer, items []auditedFeature) error {
	var b strings.Builder
	b.WriteString("flowchart LR\n")
	edgeSeen := map[string]struct{}{}
	addEdge := func(line string) {
		if _, exists := edgeSeen[line]; exists {
			return
		}
		edgeSeen[line] = struct{}{}
		b.WriteString("  ")
		b.WriteString(line)
		b.WriteByte('\n')
	}

	for _, item := range items {
		f := item.feature
		node := mermaidID("feat", item.name)
		hasEdge := false
		if f.Guard != nil && f.Guard.Row != "" {
			tbl := mermaidID("tbl", f.Guard.Row)
			addEdge(fmt.Sprintf(`%s["%s (%s)"] -. guards .-> %s[("table: %s")]`, node, item.name, f.Kind, tbl, f.Guard.Row))
			hasEdge = true
		}
		for _, svc := range slices.Sorted(maps.Keys(f.Calls)) {
			sn := mermaidID("svc", svc)
			addEdge(fmt.Sprintf(`%s["%s (%s)"] --> %s[["service: %s"]]`, node, item.name, f.Kind, sn, svc))
			hasEdge = true
		}
		for _, topic := range slices.Sorted(maps.Keys(f.Publish)) {
			tn := mermaidID("topic", topic)
			addEdge(fmt.Sprintf(`%s["%s (%s)"] --> %s(("topic: %s"))`, node, item.name, f.Kind, tn, topic))
			for _, sink := range f.Publish[topic] {
				sk := mermaidID("sink", sink)
				addEdge(fmt.Sprintf(`%s --> %s{{"sink: %s"}}`, tn, sk, sink))
			}
			hasEdge = true
		}
		if (f.Kind == "consumer" || f.Kind == "projection") && f.Topic != "" {
			tn := mermaidID("topic", f.Topic)
			addEdge(fmt.Sprintf(`%s(("topic: %s")) --> %s["%s (%s)"]`, tn, f.Topic, node, item.name, f.Kind))
			hasEdge = true
		}
		if f.Kind == "flow" && f.Completion.Topic != "" {
			tn := mermaidID("topic", f.Completion.Topic)
			addEdge(fmt.Sprintf(`%s(("topic: %s")) --> %s["%s (%s)"]`, tn, f.Completion.Topic, node, item.name, f.Kind))
		}
		_ = hasEdge
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func hasJSONValue(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed != "" && trimmed != "null"
}

func formatCounts(counts map[string]int) string {
	if len(counts) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(counts))
	for _, k := range slices.Sorted(maps.Keys(counts)) {
		parts = append(parts, fmt.Sprintf("%s=%d", k, counts[k]))
	}
	return strings.Join(parts, ", ")
}

func formatList(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ", ")
}

func mermaidID(prefix, name string) string {
	var b strings.Builder
	b.WriteString(prefix)
	b.WriteByte('_')
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
