package journey

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const filingJSON = `{
  "format": "proposal-0",
  "id": "delegated-filing",
  "version": "1.0.0",
  "origin": "Synthetic consumer. Binding names show proposed contracts. A case may have multiple instances, one per reporting event revision.",
  "initial": "ready",
  "owners": [
    "platform-operator",
    "employer-representative",
    "transmission-service",
    "reconciliation-team"
  ],
  "deadlines": [
    "dispatch-due",
    "filing-review-due",
    "provider-check-due"
  ],
  "evidence": [
    "hold-ref",
    "verified-mandate-ref",
    "handoff-ack",
    "task-ref",
    "dispatch-intent",
    "batch-protocol",
    "event-receipt",
    "rejection-ref",
    "non-receipt-proof"
  ],
  "bindings": {
    "submit-event": {
      "kind": "flow",
      "target": "reporting-event-revision"
    },
    "verify-mandate": {
      "kind": "http",
      "target": "employer-mandate"
    },
    "assign-accountant": {
      "kind": "flow",
      "target": "delegation-handoff"
    },
    "escalate-filing": {
      "kind": "schedule",
      "target": "open-filing-obligation"
    },
    "observe-provider": {
      "kind": "schedule",
      "target": "event-or-provider-journal"
    },
    "reconcile-intent": {
      "kind": "http",
      "target": "attempt-or-restore-window"
    }
  },
  "steps": [
    {
      "id": "ready",
      "owner": "transmission-service",
      "deadline": "dispatch-due",
      "reason": "filing-authorized-for-review",
      "exits": [
        {
          "via": "submit-event",
          "outcome": "authority-expired",
          "requires": [
            "hold-ref"
          ],
          "to": "authority-hold"
        },
        {
          "via": "submit-event",
          "outcome": "batch-acknowledged",
          "requires": [
            "dispatch-intent",
            "batch-protocol"
          ],
          "to": "awaiting-result"
        },
        {
          "via": "submit-event",
          "outcome": "outcome-unknown",
          "requires": [
            "dispatch-intent"
          ],
          "to": "uncertain"
        },
        {
          "via": "escalate-filing",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    },
    {
      "id": "authority-hold",
      "owner": "employer-representative",
      "deadline": "filing-review-due",
      "reason": "authority-expired",
      "exits": [
        {
          "via": "verify-mandate",
          "outcome": "authority-verified",
          "requires": [
            "verified-mandate-ref"
          ],
          "to": "ready"
        },
        {
          "via": "assign-accountant",
          "outcome": "handoff-accepted",
          "requires": [
            "handoff-ack"
          ],
          "to": "delegated"
        },
        {
          "via": "escalate-filing",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    },
    {
      "id": "awaiting-result",
      "owner": "platform-operator",
      "deadline": "provider-check-due",
      "reason": "awaiting-event-result",
      "exits": [
        {
          "via": "observe-provider",
          "outcome": "event-accepted",
          "requires": [
            "event-receipt"
          ],
          "to": "accepted"
        },
        {
          "via": "observe-provider",
          "outcome": "event-rejected",
          "requires": [
            "rejection-ref",
            "task-ref"
          ],
          "to": "correction-assigned"
        },
        {
          "via": "observe-provider",
          "outcome": "outcome-unknown",
          "requires": [
            "dispatch-intent"
          ],
          "to": "uncertain"
        },
        {
          "via": "escalate-filing",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    },
    {
      "id": "uncertain",
      "owner": "reconciliation-team",
      "deadline": "provider-check-due",
      "reason": "provider-acceptance-unknown",
      "exits": [
        {
          "via": "reconcile-intent",
          "outcome": "authoritative-non-receipt",
          "requires": [
            "non-receipt-proof"
          ],
          "to": "ready"
        },
        {
          "via": "reconcile-intent",
          "outcome": "found-protocol",
          "requires": [
            "batch-protocol"
          ],
          "to": "awaiting-result"
        },
        {
          "via": "reconcile-intent",
          "outcome": "found-acceptance",
          "requires": [
            "event-receipt"
          ],
          "to": "accepted"
        },
        {
          "via": "reconcile-intent",
          "outcome": "found-rejection",
          "requires": [
            "rejection-ref",
            "task-ref"
          ],
          "to": "correction-assigned"
        },
        {
          "via": "escalate-filing",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    }
  ],
  "terminals": {
    "accepted": "Receipt confirmed for this event revision.",
    "delegated": "Accountant acknowledged handoff. Government acceptance remains unknown.",
    "escalated": "A restricted review task now owns this obligation. No government outcome inferred.",
    "correction-assigned": "This revision was rejected. A separate task owns any subsequent revision."
  },
  "deliveryClaims": [],
  "scenarios": [
    {
      "id": "S1",
      "path": [
        "authority-expired",
        "authority-verified",
        "batch-acknowledged",
        "event-accepted"
      ],
      "expect": "accepted"
    },
    {
      "id": "S1-handoff",
      "path": [
        "authority-expired",
        "handoff-accepted"
      ],
      "expect": "delegated"
    },
    {
      "id": "S4-found",
      "path": [
        "outcome-unknown",
        "found-acceptance"
      ],
      "expect": "accepted"
    },
    {
      "id": "S4-uncertain",
      "path": [
        "outcome-unknown",
        "review-opened"
      ],
      "expect": "escalated"
    },
    {
      "id": "partial-batch-rejected-item",
      "path": [
        "batch-acknowledged",
        "event-rejected"
      ],
      "expect": "correction-assigned"
    }
  ]
}
`
const promotionJSON = `{
  "format": "proposal-0",
  "id": "promotion-history-visibility",
  "version": "1.0.0",
  "origin": "Existing parking features at d9bb026. The promise, outcomes, evidence, escalation and deadlines are illustrative. Missing delivery proof is intentional.",
  "initial": "activation",
  "owners": [
    "pricing-officer",
    "projection-service",
    "operations"
  ],
  "deadlines": [
    "activation-due",
    "projection-due",
    "visibility-review-due"
  ],
  "evidence": [
    "activation-ref",
    "refusal-ref",
    "projection-checkpoint",
    "authorized-response-ref",
    "task-ref"
  ],
  "bindings": {
    "activate-promotion": {
      "kind": "saga",
      "target": "price-pilot"
    },
    "pilot-history": {
      "kind": "projection",
      "target": "pilot_history"
    },
    "show-pilot-history": {
      "kind": "http",
      "target": "pilot_history"
    },
    "open-visibility-review": {
      "kind": "external",
      "target": "operations-review",
      "basis": "Proposed human handoff outside this example. Requires an actual acknowledgment before closure."
    }
  },
  "steps": [
    {
      "id": "activation",
      "owner": "pricing-officer",
      "deadline": "activation-due",
      "reason": "awaiting-activation",
      "exits": [
        {
          "via": "activate-promotion",
          "outcome": "activation-committed",
          "requires": [
            "activation-ref"
          ],
          "to": "awaiting-projection"
        },
        {
          "via": "activate-promotion",
          "outcome": "activation-refused",
          "requires": [
            "refusal-ref"
          ],
          "to": "refused"
        },
        {
          "via": "open-visibility-review",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    },
    {
      "id": "awaiting-projection",
      "owner": "projection-service",
      "deadline": "projection-due",
      "reason": "activation-not-yet-observed",
      "exits": [
        {
          "via": "pilot-history",
          "outcome": "projection-caught-up",
          "requires": [
            "projection-checkpoint"
          ],
          "to": "awaiting-read"
        },
        {
          "via": "open-visibility-review",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    },
    {
      "id": "awaiting-read",
      "owner": "operations",
      "deadline": "visibility-review-due",
      "reason": "awaiting-authorized-verification",
      "exits": [
        {
          "via": "show-pilot-history",
          "outcome": "authorized-view-confirmed",
          "requires": [
            "authorized-response-ref"
          ],
          "to": "visible"
        },
        {
          "via": "open-visibility-review",
          "outcome": "review-opened",
          "requires": [
            "task-ref"
          ],
          "to": "escalated"
        }
      ]
    }
  ],
  "terminals": {
    "visible": "An authorized officer received the expected promotion in the view.",
    "refused": "The promotion was refused. No delivery promised.",
    "escalated": "A separate review owns the unresolved visibility check."
  },
  "deliveryClaims": [
    {
      "from": "activate-promotion",
      "to": "pilot-history",
      "topic": "pilot.promotion-history",
      "required": true,
      "expectedDiagnostic": "J004",
      "remedy": "Declare and test a source-to-sink-to-subscription path or reviewed external bridge. Matching names alone cannot prove transport."
    }
  ],
  "scenarios": [
    {
      "id": "visibility-after-verified-transport",
      "path": [
        "activation-committed",
        "projection-caught-up",
        "authorized-view-confirmed"
      ],
      "expect": "visible"
    },
    {
      "id": "activation-with-delayed-projection",
      "path": [
        "activation-committed",
        "review-opened"
      ],
      "expect": "escalated"
    },
    {
      "id": "garage-refusal",
      "path": [
        "activation-refused"
      ],
      "expect": "refused"
    }
  ]
}
`

func example(t *testing.T, data string) Journey {
	t.Helper()
	var j Journey
	if err := json.Unmarshal([]byte(data), &j); err != nil {
		t.Fatal(err)
	}
	return j
}
func snapshot(j Journey) Snapshot {
	s := Snapshot{Features: map[string]FeatureInfo{}}
	for name, b := range j.Bindings {
		if b.Kind != "external" {
			s.Features[name] = FeatureInfo{Name: name, Kind: b.Kind}
		}
	}
	return s
}
func count(r Report, code, severity string) int {
	n := 0
	for _, d := range r.Diagnostics {
		if d.Code == code && d.Severity == severity {
			n++
		}
	}
	return n
}
func TestMissingJourneys(t *testing.T) {
	js, err := LoadAll(t.TempDir())
	if err != nil || js != nil {
		t.Fatalf("got %v, %v", js, err)
	}
}
func TestFiling(t *testing.T) {
	j := example(t, filingJSON)
	snap := snapshot(j)
	r := Audit([]Journey{j}, snap)
	for _, d := range r.Diagnostics {
		if d.Severity == "ERROR" {
			t.Error(d)
		}
	}
	if count(r, "J003", "INFO") != 1 {
		t.Fatalf("expected one correction loop: %+v", r.Diagnostics)
	}
	for _, d := range r.Diagnostics {
		if d.Code == "J003" && d.Severity == "INFO" && !strings.HasSuffix(d.Message, "authority-hold, awaiting-result, ready, uncertain") {
			t.Fatalf("unexpected correction loop: %s", d.Message)
		}
	}
	delete(snap.Features, "assign-accountant")
	if count(Audit([]Journey{j}, snap), "J001", "ERROR") == 0 {
		t.Fatal("missing unresolved binding")
	}
	head := example(t, filingJSON)
	for i := range head.Steps {
		var exits []Exit
		for _, e := range head.Steps[i].Exits {
			if e.Via != "assign-accountant" {
				exits = append(exits, e)
			}
		}
		head.Steps[i].Exits = exits
	}
	if len(Diff([]Journey{j}, []Journey{head}).Diagnostics) == 0 {
		t.Fatal("missing incompatible evolution")
	}
}

func TestClosedTwoStateTrap(t *testing.T) {
	trap := example(t, filingJSON)
	for i := range trap.Steps {
		if trap.Steps[i].ID == "ready" || trap.Steps[i].ID == "authority-hold" {
			var exits []Exit
			for _, e := range trap.Steps[i].Exits {
				if e.To == "ready" || e.To == "authority-hold" {
					exits = append(exits, e)
				}
			}
			trap.Steps[i].Exits = exits
		}
	}
	if count(Audit([]Journey{trap}, snapshot(trap)), "J003", "ERROR") == 0 {
		t.Fatal("missing closed trap")
	}
}
func TestPromotion(t *testing.T) {
	j := example(t, promotionJSON)
	s := snapshot(j)
	from := s.Features["activate-promotion"]
	from.SourceFile = "examples/parking/features/activate-promotion/feature.json"
	from.PublishedTopics = map[string][]string{"pilot.promotion-history": {}}
	s.Features["activate-promotion"] = from
	to := s.Features["pilot-history"]
	to.ConsumedTopic = "pilot.promotion-history"
	s.Features["pilot-history"] = to
	r := Audit([]Journey{j}, s)
	if count(r, "J004", "ERROR") != 1 || !strings.Contains(r.Diagnostics[0].Message, "pilot.promotion-history") {
		t.Fatalf("missing delivery diagnostic: %+v", r.Diagnostics)
	}
	from.PublishedTopics["pilot.promotion-history"] = []string{"events"}
	s.Features["activate-promotion"] = from
	if count(Audit([]Journey{j}, s), "J004", "ERROR") != 0 {
		t.Fatal("delivery should resolve")
	}
}
func TestManual(t *testing.T) {
	for _, tc := range []struct{ data, role, expected, excluded string }{{filingJSON, "employer-representative", "authority-hold", "awaiting-result"}, {promotionJSON, "pricing-officer", "activation", "awaiting-projection"}} {
		j := example(t, tc.data)
		a := RenderManual(j, tc.role, nil)
		b := RenderManual(j, tc.role, nil)
		if sha256.Sum256([]byte(a)) != sha256.Sum256([]byte(b)) || !strings.Contains(a, "## "+tc.expected) || strings.Contains(a, "## "+tc.excluded) {
			t.Fatalf("unexpected manual: %s", a)
		}
	}
}
func TestUnknownField(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "journeys", "x", "1")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "journey.json"), []byte(`{"unexpected":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAll(root); err == nil {
		t.Fatal("expected unknown field error")
	}
}

func TestLoadAndDigest(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "journeys", "delegated-filing", "1.0.0")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "journey.json")
	if err := os.WriteFile(path, []byte(filingJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	first, err := LoadAll(root)
	if err != nil || len(first) != 1 {
		t.Fatalf("load: %v %v", first, err)
	}
	var source any
	if err = json.Unmarshal([]byte(filingJSON), &source); err != nil {
		t.Fatal(err)
	}
	compact, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, compact, 0o600); err != nil {
		t.Fatal(err)
	}
	second, err := LoadAll(root)
	if err != nil || len(second) != 1 {
		t.Fatalf("load: %v %v", second, err)
	}
	if first[0].Digest == "" || first[0].Digest != second[0].Digest || first[0].SourcePath != "journeys/delegated-filing/1.0.0/journey.json" {
		t.Fatal("unstable digest or source path")
	}
}

const automatedParkingJSON = `{
  "format": "proposal-0",
  "id": "automated-promotion-projection",
  "version": "1.0.0",
  "origin": "Fully automated parking projection with no human owners, deadlines, or signed evidence.",
  "initial": "activate",
  "bindings": {
    "activate-promotion": {
      "kind": "saga",
      "target": "price-pilot"
    },
    "pilot-history": {
      "kind": "projection",
      "target": "pilot_history"
    }
  },
  "steps": [
    {
      "id": "activate",
      "exits": [
        {
          "via": "activate-promotion",
          "outcome": "activation-committed",
          "to": "project"
        },
        {
          "via": "activate-promotion",
          "outcome": "activation-refused",
          "to": "refused"
        }
      ]
    },
    {
      "id": "project",
      "exits": [
        {
          "via": "pilot-history",
          "outcome": "projection-updated",
          "to": "projected"
        }
      ]
    }
  ],
  "terminals": {
    "projected": "The promotion history projection observed the activation.",
    "refused": "The promotion activation was refused."
  },
  "deliveryClaims": [
    {
      "from": "activate-promotion",
      "to": "pilot-history",
      "topic": "pilot.promotion-history",
      "required": true,
      "remedy": "Configure a topic sink and projection subscription."
    }
  ],
  "scenarios": [
    {
      "id": "happy-path",
      "path": ["activation-committed", "projection-updated"],
      "expect": "projected"
    }
  ]
}`

func TestAutomatedParkingJourneyWithoutPlaceholders(t *testing.T) {
	j := example(t, automatedParkingJSON)
	s := snapshot(j)
	from := s.Features["activate-promotion"]
	from.SourceFile = "examples/parking/features/activate-promotion/feature.json"
	from.PublishedTopics = map[string][]string{"pilot.promotion-history": {}}
	s.Features["activate-promotion"] = from
	to := s.Features["pilot-history"]
	to.ConsumedTopic = "pilot.promotion-history"
	s.Features["pilot-history"] = to

	r := Audit([]Journey{j}, s)
	if count(r, "J004", "ERROR") != 1 {
		t.Fatalf("expected J004 on null sink, got %+v", r.Diagnostics)
	}
	if count(r, "J002", "ERROR") != 0 {
		t.Fatalf("automated journey without owners/deadlines should not emit J002: %+v", r.Diagnostics)
	}

	from.PublishedTopics["pilot.promotion-history"] = []string{"events"}
	s.Features["activate-promotion"] = from
	r2 := Audit([]Journey{j}, s)
	if len(r2.Diagnostics) != 0 {
		t.Fatalf("expected 0 diagnostics when delivery sink configured, got %+v", r2.Diagnostics)
	}
}

func TestHumanStepRequiresOwner(t *testing.T) {
	j := example(t, automatedParkingJSON)
	j.Steps[0].Human = true
	s := snapshot(j)
	from := s.Features["activate-promotion"]
	from.PublishedTopics = map[string][]string{"pilot.promotion-history": {"events"}}
	s.Features["activate-promotion"] = from
	to := s.Features["pilot-history"]
	to.ConsumedTopic = "pilot.promotion-history"
	s.Features["pilot-history"] = to

	r := Audit([]Journey{j}, s)
	if count(r, "J002", "ERROR") != 1 {
		t.Fatalf("expected J002 when human step omits owner, got %+v", r.Diagnostics)
	}
}

func TestDeliverySinkRoutes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sinks     []string
		catalog   map[string]SinkInfo
		wantError bool
	}{
		{"internal", []string{}, nil, true},
		{"elsewhere", []string{"events"}, map[string]SinkInfo{"events": {Topics: []string{"other.topic"}}}, true},
		{"multiple", []string{"other", "events"}, map[string]SinkInfo{"other": {Topics: []string{"other.topic"}}, "events": {Topics: []string{"pilot.promotion-history"}}}, false},
		{"unknown", []string{"missing"}, map[string]SinkInfo{"events": {}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := example(t, automatedParkingJSON)
			s := snapshot(j)
			from := s.Features["activate-promotion"]
			from.PublishedTopics = map[string][]string{"pilot.promotion-history": tc.sinks}
			s.Features["activate-promotion"] = from
			to := s.Features["pilot-history"]
			to.ConsumedTopic = "pilot.promotion-history"
			s.Features["pilot-history"] = to
			s.Sinks = tc.catalog
			r := Audit([]Journey{j}, s)
			if (count(r, "J004", "ERROR") != 0) != tc.wantError {
				t.Fatalf("unexpected diagnostics: %+v", r.Diagnostics)
			}
			if !tc.wantError && r.Journeys[0].Edges[0].Confidence != StructurallyChecked {
				t.Fatalf("unexpected confidence: %+v", r.Journeys[0].Edges[0])
			}
		})
	}
}

func TestExternalBridgeConfidence(t *testing.T) {
	j := example(t, automatedParkingJSON)
	j.Bindings["activate-promotion"] = Binding{Kind: "external", Basis: "external bridge"}
	s := snapshot(j)
	from := s.Features["activate-promotion"]
	from.PublishedTopics = map[string][]string{"pilot.promotion-history": {"events"}}
	s.Features["activate-promotion"] = from
	to := s.Features["pilot-history"]
	to.ConsumedTopic = "pilot.promotion-history"
	s.Features["pilot-history"] = to
	r := Audit([]Journey{j}, s)
	if count(r, "J004", "ERROR") != 0 || r.Journeys[0].Edges[0].Confidence != Declared {
		t.Fatalf("external bridge: %+v", r)
	}
}

func TestSnapshotJSONBoundaryEquivalence(t *testing.T) {
	j := example(t, automatedParkingJSON)
	j.SourcePath = "journeys/parking/1/journey.json"
	s := snapshot(j)
	from := s.Features["activate-promotion"]
	from.SourceFile = "features/activate/feature.json"
	from.PublishedTopics = map[string][]string{"pilot.promotion-history": {"events", "other"}, "internal": {}}
	s.Features["activate-promotion"] = from
	to := s.Features["pilot-history"]
	to.ConsumedTopic = "pilot.promotion-history"
	s.Features["pilot-history"] = to
	s.Sinks = map[string]SinkInfo{"events": {Name: "events", Type: "broker", Topics: []string{"other.topic"}}}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var restored Snapshot
	if err = json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	before, err := json.Marshal(Audit([]Journey{j}, s))
	if err != nil {
		t.Fatal(err)
	}
	after, err := json.Marshal(Audit([]Journey{j}, restored))
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("reports differ:\n%s\n%s", before, after)
	}
}

func TestDiffRejectsHandoffErasure(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Step)
	}{
		{"human", func(s *Step) { s.Human = false }},
		{"owner", func(s *Step) { s.Owner = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := example(t, filingJSON)
			head := example(t, filingJSON)
			base.Steps[0].Human, base.Steps[0].Owner = true, "owner"
			head.Steps[0].Human, head.Steps[0].Owner = true, "owner"
			tc.edit(&head.Steps[0])
			if count(Report{Diagnostics: Diff([]Journey{base}, []Journey{head}).Diagnostics}, "J006", "ERROR") != 1 {
				t.Fatal("missing J006 handoff diagnostic")
			}
		})
	}
}
