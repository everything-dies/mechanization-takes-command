package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// InitAgentResult holds the lists of files created and skipped by initAgentHarness.
type InitAgentResult struct {
	Created []string `json:"created"`
	Skipped []string `json:"skipped"`
}

type AgentHarnessResult struct {
	Created []string `json:"created"`
	Updated []string `json:"updated"`
	Removed []string `json:"removed"`
	Skipped []string `json:"skipped"`
}

type InitAgentOptions struct {
	Root      string
	HomeDir   string
	Agents    string
	Uninstall bool
	DryRun    bool
	Force     bool
}

const mcpJSON = `{
  "mcpServers": {
    "mtc": {
      "command": "go",
      "args": ["tool", "mtc", "-mcp"]
    }
  }
}`
const agentsMarkdown = `# Mechanization Takes Command (mtc) — Agent Guidance

## The 3-File Feature Contract

Each feature lives in its own directory under ` + "`features/<name>/`" + `. The contract consists of three files:

| File | Author | Purpose |
|---|---|---|
| ` + "`feature.json`" + ` | Team / Spec | Declares the feature's contract: kind, route or topic, roles, invariants, and work mode. |
| ` + "`contracts.go`" + ` | **You** | Pure Go business decisions: type declarations and decision functions. One decision per function. |
| ` + "`zz_generated.go`" + ` | ` + "`go tool mtc`" + ` | Typed wiring, tenant isolation, parameter binding, transactions, and HTTP/queue dispatch. **Never edit this file.** |

## Progressive-Disclosure Routing into REFERENCE.md

Read Part 1 before writing any feature. Then read only the part matching the ` + "`kind`" + ` in your ` + "`feature.json`" + `:

| Your ` + "`feature.json`" + ` has | Read in ` + "`REFERENCE.md`" + ` |
|---|---|
| no ` + "`kind`" + `, or ` + "`\"kind\": \"http\"`" + ` | Part 1, then Part 2 (HTTP endpoints) |
| ` + "`\"kind\": \"saga\"`" + ` | Part 1, then Part 3 (Sagas with compensation) |
| ` + "`\"kind\": \"consumer\"`" + ` | Part 1, then Part 4 (Message consumers with deduplication) |
| ` + "`\"kind\": \"projection\"`" + ` | Part 1, then Part 5 (Ordered event read models) |
| a need that no contract covers | Part 1, then Part 6 (Custom contracts) |
| ` + "`\"kind\": \"schedule\"`" + ` | Part 1, then Part 7 (Schedules, sweeps, and polling) |

## Compile-Time AST Wall

The ` + "`mtc`" + ` generator enforces strict AST guardrails at build time. Violations reject generation before compilation:

- **Forbidden Imports:** Never import ` + "`database/sql`" + `, ` + "`github.com/jackc/pgx`" + `, ` + "`net/http`" + `, or third-party HTTP/database clients in feature code.
- **Clock:** Never call ` + "`time.Now()`" + ` or ` + "`time.Sleep()`" + `. Use ` + "`env.Clock.Now()`" + ` or ` + "`services.Clock`" + `.
- **Transactions:** Never open raw transactions or call ` + "`platform.Scoped`" + `. Every transaction provided via ` + "`env.Tx`" + ` is already scoped to the caller's tenant.
- **Locking:** Never call ` + "`tx.Lock`" + `. Declare ` + "`\"work\": \"claim\"`" + ` in ` + "`feature.json`" + ` to coordinate concurrent work.
- **Outbox Publishing:** Never call ` + "`Queue.Publish`" + ` directly. Use ` + "`env.Publish(topic, body)`" + ` to commit events atomically with business state.
- **Relational Tables:** Import ` + "`store/tables`" + ` and use typed table handles (` + "`tables.<Name>.Find`" + `, ` + "`tables.<Name>.Get`" + `, ` + "`tables.<Name>.Put`" + `, ` + "`tables.<Name>.Replace`" + `).
- **External Services:** Remote clients live in ` + "`app.Services`" + ` (available to ` + "`Prepare`" + `, ` + "`Ask`" + `, ` + "`Optional`" + `, and saga steps). Transactional contracts receive ` + "`factory.Env`" + ` without external service handles to keep transactions fast and infallible.

## The Repair and Verification Loop (Way B+)

1. **Read ` + "`feature.json`" + `**: Understand the route/topic, work mode, and roles.
2. **Run ` + "`go generate ./...`" + `**: If ` + "`contracts.go`" + ` is missing, the generator writes a complete stub containing every required type and function with decision comments. If signatures mismatch, it reports exact signatures.
3. **Author decisions in ` + "`contracts.go`" + `**: Implement the decision functions and declare request/response types (` + "`Input`" + `, ` + "`Output`" + `, ` + "`State`" + `, etc.).
4. **Build & Test**:
   ` + "```sh\n   go generate ./... && go build ./... && go test -race ./features/<name>/\n   ```" + `
5. **Audit & Lint**:
   ` + "```sh\n   go tool mtc -audit\n   go tool mtc -lint-migrations -fail-on ERROR\n   ```" + `

## Built-in MCP Oracle (` + "`go tool mtc -mcp`" + `)

Inspect the architecture and blast radius directly via the MCP server configured in ` + "`.mcp.json`" + `:

- ` + "`mtc_blast_radius`" + `: Impact graph for a table or feature across 1 or 2 dependency hops.
- ` + "`mtc_forensics`" + `: Static contention hotspots, deadlock cycles, cyclic foreign keys, and SSI hazards.
- ` + "`mtc_audit`" + `: Static security, tenancy, isolation, and guardrail inventory.
- ` + "`mtc_lint_migrations`" + `: Zero-downtime PostgreSQL 17 lock and rewrite safety linter.
- ` + "`mtc_slots`" + `: Contract vocabulary manifest for features.
- ` + "`mtc_anatomy_diff`" + `: Compare base and head anatomy snapshots against severity gates.
`

func initAgentHarness(root string, force bool) (InitAgentResult, error) {
	rootHandle, err := os.OpenRoot(root)
	if err != nil {
		return InitAgentResult{}, err
	}
	defer func() { _ = rootHandle.Close() }()

	res := InitAgentResult{
		Created: make([]string, 0, 2),
		Skipped: make([]string, 0, 2),
	}

	targets := []struct {
		name    string
		content string
	}{
		{name: "AGENTS.md", content: agentsMarkdown},
		{name: ".mcp.json", content: mcpJSON},
	}

	for _, target := range targets {
		_, statErr := rootHandle.Stat(target.name)
		if statErr == nil && !force {
			res.Skipped = append(res.Skipped, target.name)
			continue
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return res, statErr
		}
		if writeErr := rootHandle.WriteFile(target.name, []byte(target.content), 0o600); writeErr != nil {
			return res, writeErr
		}
		res.Created = append(res.Created, target.name)
	}

	return res, nil
}

func writeInitAgentText(w io.Writer, res InitAgentResult) error {
	for _, p := range res.Created {
		if _, err := fmt.Fprintf(w, "created %s\n", p); err != nil {
			return err
		}
	}
	for _, p := range res.Skipped {
		if _, err := fmt.Fprintf(w, "skipped %s (already exists)\n", p); err != nil {
			return err
		}
	}
	return nil
}

func writeManageAgentText(w io.Writer, res AgentHarnessResult) error {
	for _, p := range res.Created {
		if _, err := fmt.Fprintf(w, "created %s\n", p); err != nil {
			return err
		}
	}
	for _, p := range res.Updated {
		if _, err := fmt.Fprintf(w, "updated %s\n", p); err != nil {
			return err
		}
	}
	for _, p := range res.Removed {
		if _, err := fmt.Fprintf(w, "removed from %s\n", p); err != nil {
			return err
		}
	}
	for _, p := range res.Skipped {
		if _, err := fmt.Fprintf(w, "skipped %s\n", p); err != nil {
			return err
		}
	}
	return nil
}

func upsertJSONMCPServer(b []byte, key string, mcpConfig map[string]any) ([]byte, bool, error) {
	var rootMap map[string]any
	if len(b) > 0 {
		if err := json.Unmarshal(b, &rootMap); err != nil {
			return nil, false, err
		}
	} else {
		rootMap = make(map[string]any)
	}

	serversRaw, ok := rootMap[key]
	var servers map[string]any
	if ok {
		if s, isMap := serversRaw.(map[string]any); isMap {
			servers = s
		} else {
			servers = make(map[string]any)
		}
	} else {
		servers = make(map[string]any)
	}

	if mtc, exists := servers["mtc"]; exists {
		// already has mtc, check if identical
		mtcBytes, _ := json.Marshal(mtc)
		newBytes, _ := json.Marshal(mcpConfig)
		if string(mtcBytes) == string(newBytes) {
			return nil, false, nil // no change
		}
	}

	servers["mtc"] = mcpConfig
	rootMap[key] = servers

	out, err := json.MarshalIndent(rootMap, "", "  ")
	if err != nil {
		return nil, false, err
	}
	return append(out, '\n'), true, nil
}

func removeJSONMCPServer(b []byte, key string) ([]byte, bool, error) {
	if len(b) == 0 {
		return nil, false, nil
	}
	var rootMap map[string]any
	if err := json.Unmarshal(b, &rootMap); err != nil {
		return nil, false, err
	}

	serversRaw, ok := rootMap[key]
	if !ok {
		return nil, false, nil
	}
	servers, isMap := serversRaw.(map[string]any)
	if !isMap {
		return nil, false, nil
	}

	if _, exists := servers["mtc"]; !exists {
		return nil, false, nil
	}

	delete(servers, "mtc")
	if len(servers) == 0 {
		delete(rootMap, key)
	} else {
		rootMap[key] = servers
	}

	out, err := json.MarshalIndent(rootMap, "", "  ")
	if err != nil {
		return nil, false, err
	}
	return append(out, '\n'), true, nil
}

func DetectLocalAgents(homeDir string) map[string]bool {
	detected := make(map[string]bool)
	homeHandle, err := os.OpenRoot(homeDir)
	if err != nil {
		return detected
	}
	defer func() { _ = homeHandle.Close() }()

	if _, err := homeHandle.Stat(".claude"); err == nil {
		detected["claude"] = true
	}
	if _, err := homeHandle.Stat(".cursor"); err == nil {
		detected["cursor"] = true
	}
	if _, err := homeHandle.Stat(".codex"); err == nil {
		detected["codex"] = true
	}
	if _, err := homeHandle.Stat(filepath.Join(".config", "opencode")); err == nil {
		detected["opencode"] = true
	}
	if _, err := homeHandle.Stat(".gemini"); err == nil {
		detected["gemini"] = true
	}
	return detected
}

func ManageAgentHarness(opts InitAgentOptions) (AgentHarnessResult, error) {
	var res AgentHarnessResult

	rootHandle, err := os.OpenRoot(opts.Root)
	if err != nil {
		return res, err
	}
	defer func() { _ = rootHandle.Close() }()

	targets := strings.Split(opts.Agents, ",")
	agentSet := make(map[string]bool)
	for _, t := range targets {
		t = strings.TrimSpace(t)
		if t == "all" {
			agentSet["repo"] = true
			agentSet["claude"] = true
			agentSet["cursor"] = true
			agentSet["codex"] = true
			agentSet["opencode"] = true
			agentSet["gemini"] = true
		} else if t != "" {
			agentSet[t] = true
		}
	}

	stdMcpCfg := map[string]any{
		"command": "go",
		"args":    []any{"tool", "mtc", "-mcp"},
	}
	opencodeMcpCfg := map[string]any{
		"type":    "local",
		"command": []any{"go", "tool", "mtc", "mcp"},
		"enabled": true,
	}

	configs := []struct {
		agent      string
		file       string
		key        string
		cfg        map[string]any
		needsAgent bool
	}{
		{"repo", ".mcp.json", "mcpServers", stdMcpCfg, true},
		{"claude", ".mcp.json", "mcpServers", stdMcpCfg, true},
		{"codex", ".mcp.json", "mcpServers", stdMcpCfg, true},
		{"cursor", ".cursor/mcp.json", "mcpServers", stdMcpCfg, false},
		{"gemini", ".gemini/settings.json", "mcpServers", stdMcpCfg, false},
		{"opencode", "opencode.json", "mcp", opencodeMcpCfg, false},
	}

	for _, c := range configs {
		if !agentSet[c.agent] {
			continue
		}

		if opts.Uninstall {
			b, statErr := os.ReadFile(filepath.Join(opts.Root, filepath.FromSlash(c.file)))
			if statErr == nil {
				newB, changed, err := removeJSONMCPServer(b, c.key)
				if err != nil {
					return res, err
				}
				if changed {
					if !opts.DryRun {
						if err := writeToRootOrMkdir(rootHandle, c.file, newB); err != nil {
							return res, err
						}
					}
					res.Removed = append(res.Removed, c.file)
				}
			}
		} else {
			b, statErr := os.ReadFile(filepath.Join(opts.Root, filepath.FromSlash(c.file)))
			if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
				return res, statErr
			}
			newB, changed, err := upsertJSONMCPServer(b, c.key, c.cfg)
			if err != nil {
				if opts.Force && c.agent == "repo" {
					// Fallback if malformed
					newB, changed, _ = upsertJSONMCPServer(nil, c.key, c.cfg)
				} else {
					return res, err
				}
			}

			if changed {
				if !opts.DryRun {
					if err := writeToRootOrMkdir(rootHandle, c.file, newB); err != nil {
						return res, err
					}
				}
				if statErr == nil {
					res.Updated = append(res.Updated, c.file)
				} else {
					res.Created = append(res.Created, c.file)
				}
			} else {
				res.Skipped = append(res.Skipped, c.file)
			}
		}

		if c.needsAgent && !opts.Uninstall {
			_, statErr := rootHandle.Stat("AGENTS.md")
			switch {
			case statErr == nil:
				if opts.Force && c.agent == "repo" {
					if !opts.DryRun {
						if err := rootHandle.WriteFile("AGENTS.md", []byte(agentsMarkdown), 0o600); err != nil {
							return res, err
						}
					}
					res.Updated = append(res.Updated, "AGENTS.md")
				} else {
					res.Skipped = append(res.Skipped, "AGENTS.md")
				}
			case errors.Is(statErr, os.ErrNotExist):
				if !opts.DryRun {
					if err := rootHandle.WriteFile("AGENTS.md", []byte(agentsMarkdown), 0o600); err != nil {
						return res, err
					}
				}
				res.Created = append(res.Created, "AGENTS.md")
			default:
				return res, statErr
			}
		}
	}

	// Deduplicate Skipped since AGENTS.md might be skipped multiple times
	res.Skipped = dedup(res.Skipped)
	res.Created = dedup(res.Created)
	res.Updated = dedup(res.Updated)
	res.Removed = dedup(res.Removed)

	return res, nil
}

func writeToRootOrMkdir(root *os.Root, path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir != "." {
		dirs := strings.Split(dir, string(filepath.Separator))
		current := ""
		for _, d := range dirs {
			if current == "" {
				current = d
			} else {
				current = current + string(filepath.Separator) + d
			}
			if _, statErr := root.Stat(current); os.IsNotExist(statErr) {
				if err := root.Mkdir(current, 0755); err != nil && !os.IsExist(err) {
					return err
				}
			}
		}
	}
	return root.WriteFile(path, data, 0o600)
}

func dedup(s []string) []string {
	var res []string
	seen := make(map[string]bool)
	for _, v := range s {
		if !seen[v] {
			res = append(res, v)
			seen[v] = true
		}
	}
	return res
}
