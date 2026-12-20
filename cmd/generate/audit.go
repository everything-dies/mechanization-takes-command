package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// AuditDeclaration accepts an action with optional redactions, or an explicit opt-out.
type AuditDeclaration struct {
	Action    string   `json:"action"`
	Hide      []string `json:"hide"`
	specified bool
}

func (audit *AuditDeclaration) UnmarshalJSON(raw []byte) error {
	if bytes.Equal(raw, []byte("false")) {
		*audit = AuditDeclaration{specified: true}
		return nil
	}
	type declaration AuditDeclaration
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode((*declaration)(audit)); err != nil {
		return fmt.Errorf("audit: %w", err)
	}
	if strings.TrimSpace(audit.Action) == "" {
		return errors.New("audit.action is required for an audit object")
	}
	audit.specified = true
	return nil
}

func (feature *Feature) automaticAudit() bool {
	return feature.Resource != nil && feature.Resource.Row != "" && (feature.Work == "apply" || feature.Work == "claim")
}

func (feature *Feature) auditWiring(present map[string]bool) string {
	if feature.Audit.Action == "" {
		return ""
	}
	settings := "AuditSettings: " + feature.auditSettings() + ",\n"
	if present["Audit"] {
		settings += "Audit: Audit,\n"
	}
	return settings
}

func (feature *Feature) auditSettings() string {
	return fmt.Sprintf("factory.AuditSettings{Action: %q, Hide: %s}", feature.Audit.Action, stringList(feature.Audit.Hide, "string"))
}
