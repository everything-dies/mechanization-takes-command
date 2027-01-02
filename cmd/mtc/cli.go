package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const cliVersion = "v0.21.0"

type satelliteSpec struct {
	Name    string
	Module  string
	Seam    string
	Summary string
	Snippet string
}

var officialSatellites = []satelliteSpec{
	{
		Name:    "guard",
		Module:  "github.com/everything-dies/mtc-guard",
		Seam:    "host.Settings.WrapHandler",
		Summary: "Adaptive concurrency load-shedding and work-conserving per-tenant bulkheads",
		Snippet: `guard := mtcguard.New(mtcguard.Config{
	InitialLimit:   64,
	BusyThreshold:  0.50,
	MaxTenantShare: 0.40,
	TenantFunc:     mtcguard.TokenTenantFunc(tokens),
})
settings.WrapHandler = guard.Wrap`,
	},
	{
		Name:    "coalesce",
		Module:  "github.com/everything-dies/mtc-coalesce",
		Seam:    "host.Settings.RegisterMetrics + platform.Tx / pgx.Tx",
		Summary: "Bounded per-tenant high-frequency write coalescing with monotonic/delta folding and atomic PG 17 batch flushes",
		Snippet: `c := mtccoalesce.New(mtccoalesce.Config[int64]{
	MaxKeys:       10_000,
	FlushInterval: 250 * time.Millisecond,
	Merge:         mtccoalesce.AddInt64,
	Flush:         flushTenantBatch,
})
settings.RegisterMetrics = func(m metric.Meter) (func(context.Context) error, error) {
	reg, err := c.RegisterMetrics(m)
	if err != nil || reg == nil {
		return nil, err
	}
	return func(context.Context) error { return reg.Unregister() }, nil
}`,
	},
	{
		Name:    "auth",
		Module:  "github.com/everything-dies/mtc-auth",
		Seam:    "host.Settings.WrapHandler",
		Summary: "OIDC/OAuth 2.1 PKCE BFF with __Host- HttpOnly cookies, single-flight refresh rotation, and step-up MFA",
		Snippet: `bff, err := mtcauth.NewBFF(cfg)
settings.WrapHandler = bff.Wrap`,
	},
	{
		Name:    "approvals",
		Module:  "github.com/everything-dies/mtc-approvals",
		Seam:    "platform.Tx / pgx.Tx",
		Summary: "Per-tenant dynamic approval rules, parallel-quorum chains, and anti-self-approval enforcement",
		Snippet: `engine := mtcapprovals.NewEngine(policy)
state, err := engine.Open(ctx, actor, payload)`,
	},
	{
		Name:    "realtime",
		Module:  "github.com/everything-dies/mtc-realtime",
		Seam:    "host.Settings.WrapHandler + platform.Sink",
		Summary: "Tenant-isolated WebSockets and SSE with Last-Event-ID replay and outbox Hub.SinkAdapter",
		Snippet: `hub := mtcrealtime.NewHub(mtcrealtime.HubConfig{})
gateway := mtcrealtime.NewGateway(hub, tokens, mtcrealtime.GatewayConfig{})
settings.WrapHandler = gateway.Wrap`,
	},
	{
		Name:    "graphql",
		Module:  "github.com/everything-dies/mtc-graphql",
		Seam:    "Compiler IR (-openapi) + WrapHandler",
		Summary: "Zero-drift GraphQL SDL compiler and in-process gateway inheriting mtc auth, MFA, and RLS",
		Snippet: `// Compile SDL from mtc export openapi:
//   go run github.com/everything-dies/mtc-graphql/cmd/mtc-graphql -in openapi.json -out schema.graphql
gateway, err := mtcgraphql.NewGateway(schemaSDL, serviceHTTP, mtcgraphql.GatewayConfig{})
settings.WrapHandler = gateway.Wrap`,
	},
	{
		Name:    "grpc",
		Module:  "github.com/everything-dies/mtc-grpc",
		Seam:    "Compiler IR (-openapi) + WrapHandler",
		Summary: "Zero-drift proto3 compiler and zero-reflection Connect/gRPC/gRPC-Web gateway inheriting mtc auth, MFA, and RLS",
		Snippet: `// Compile proto3 from mtc export openapi:
//   go run github.com/everything-dies/mtc-grpc/cmd/mtc-grpc -openapi openapi.json -out service.proto
gateway, err := mtcgrpc.NewGateway(mtcgrpc.GatewayConfig{OpenAPI: openapi, Anatomy: anatomy, SkipUnsupportedMedia: true})
settings.WrapHandler = gateway.Wrap`,
	},
	{
		Name:    "blob",
		Module:  "github.com/everything-dies/mtc-blob",
		Seam:    "host.Settings.OpenFiles",
		Summary: "Object storage buckets (S3, GCS, Azure, local file, memory) via gocloud.dev/blob",
		Snippet: `settings.OpenFiles = mtcblob.Open`,
	},
	{
		Name:    "kafka",
		Module:  "github.com/everything-dies/mtc-kafka",
		Seam:    "host.Settings.OpenTopicSink",
		Summary: "Apache Kafka outbox topic sink backed by IBM/sarama",
		Snippet: `settings.OpenTopicSink = mtckafka.OpenTopicSink`,
	},
	{
		Name:    "pubsub",
		Module:  "github.com/everything-dies/mtc-pubsub",
		Seam:    "host.Settings.OpenQueue + OpenTopicSink",
		Summary: "Google Cloud Pub/Sub pull subscription runner and outbox topic sink",
		Snippet: `settings.OpenQueue = mtcpubsub.OpenQueue
settings.OpenTopicSink = mtcpubsub.OpenTopicSink`,
	},
	{
		Name:    "rag",
		Module:  "github.com/everything-dies/mtc-rag",
		Seam:    "pgx.Tx / pgxpool.Pool + RegisterMetrics",
		Summary: "Zero-external-vector-DB PG 17 hybrid retrieval (tsvector + pg_trgm + pgvector RRF) under FORCE RLS",
		Snippet: `ragMetrics, err := mtcrag.RegisterMetrics(meter)
ragStore := mtcrag.NewStore(ragMetrics)
// Compute query embeddings in Prepare (outside DB tx), then search inside the tenant transaction:
results, err := ragStore.SearchTx(ctx, tx, mtcrag.SearchParams{Query: q, QueryEmbedding: vec, K: 60, Limit: 10})`,
	},
	{
		Name:    "sim",
		Module:  "github.com/everything-dies/mtc-sim",
		Seam:    "platform.Store + platform.Clock + platform.Sink",
		Summary: "TigerBeetle VOPR-style seeded Deterministic Simulation Testing (faults, virtual clock, swarm profiles, invariant verification)",
		Snippet: `sim.RunMatrix(t, 50, func(t testing.TB, env *sim.Env) {
	store := sim.NewMemoryStore(env.Clock)
	faultStore := sim.NewFaultStore(store, env)
	// Drive your Saga, FlowEndpoint, Outbox, Coalescer, or Auth BFF deterministically;
	// reproduce any failure with: MTC_SIM_SEED=<seed> go test -v ./...
	_ = faultStore
})`,
	},
}

var topLevelCommands = []string{
	"gen", "init", "check", "audit", "lint", "anatomy", "export", "journey", "repro", "add", "mcp", "dev", "version", "help",
}

func runCLI(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return runLegacyFlags(args, stdin, stdout, stderr)
	}
	first := args[0]
	if first == "-h" || first == "--help" || first == "-help" {
		writeRootHelp(stdout)
		return 0
	}
	if strings.HasPrefix(first, "-") {
		return runLegacyFlags(args, stdin, stdout, stderr)
	}
	switch first {
	case "help":
		return runHelpCommand(args[1:], stdout, stderr)
	case "version":
		_, _ = fmt.Fprintf(stdout, "mtc %s\n", cliVersion)
		return 0
	case "gen":
		return runGenCommand(args[1:], stdout, stderr)
	case "init":
		return runInitCommand(args[1:], stdout, stderr)
	case "check":
		return runCheckCommand(args[1:], stdout, stderr)
	case "audit":
		return runAuditCommand(args[1:], stdout, stderr)
	case "lint":
		return runLintCommand(args[1:], stdout, stderr)
	case "anatomy":
		return runAnatomyCommand(args[1:], stdout, stderr)
	case "export":
		return runExportCommand(args[1:], stdout, stderr)
	case "journey":
		return runJourneyCommand(args[1:], stdout, stderr)
	case "repro":
		return runReproCommand(args[1:], stdout, stderr)
	case "add":
		return runAddCommand(args[1:], stdout, stderr)
	case "mcp":
		return runMCPCommand(args[1:], stdin, stdout, stderr)
	case "dev":
		return runDevCommand(args[1:], stdout, stderr)
	default:
		// Preserve legacy positional usage such as `go tool mtc features service`.
		if info, err := os.Stat(filepath.Clean(first)); err == nil && info.IsDir() {
			return runLegacyFlags(args, stdin, stdout, stderr)
		}
		_, _ = fmt.Fprintf(stderr, "mtc: unknown command %q\n", first)
		if suggestion := closestCommand(first, topLevelCommands); suggestion != "" {
			_, _ = fmt.Fprintf(stderr, "Did you mean: mtc %s\n", suggestion)
		}
		_, _ = fmt.Fprintln(stderr, "Run 'mtc help' for usage.")
		return 1
	}
}

func writeRootHelp(w io.Writer) {
	_, _ = fmt.Fprintf(w, `mtc %s — contract-first Go backend compiler & toolkit

Usage:
  mtc <command> [flags] [args]      (or: go tool mtc <command> ...)

Build & Scaffold:
  gen        Generate typed wiring, schema, and tables (default when run with no args)
  init       Scaffold a new service ('mtc init <module>') or agent harness ('mtc init agent')
  add        List or install official Circle 2 satellites ('mtc add guard')
  dev        Single-command local dev loop

Verify & Audit:
  check      Run all static gates in one command (imports, audit, migrations, journeys)
  audit      Architecture, invariant, and Trusted-Base ledger ('--json')
  lint       Zero-downtime PostgreSQL 17 migration linter ('--json', '--fail-on')

Inspect & Export:
  anatomy    Interactive HTML X-Ray, JSON IR, or PR diff ('html' | 'json' | 'diff')
  export     Emit typed artifacts ('openapi' | 'ts-client' | 'graph' | 'slots')
  journey    Business Journeys ('audit' | 'json' | 'diff' | 'manual' | 'tla')

Debug & Agents:
  repro      Zero-PII bug reproduction ('sql' | 'ts' | 'serve')
  mcp        Serve the read/inspect/verify MCP oracle over stdio
  version    Print mtc CLI version

Run 'mtc help <command>' or 'mtc <command> -h' for command-specific flags.
All legacy flat flags (-audit, -anatomy-json, -repro-sql, etc.) remain supported.
`, cliVersion)
}

func splitSubcommand(args []string) (string, []string, bool) {
	for i, a := range args {
		return a, args[i+1:], true
	}
	return "", nil, false
}

func runHelpCommand(args []string, stdout, stderr io.Writer) int {
	target, _, ok := splitSubcommand(args)
	if !ok {
		writeRootHelp(stdout)
		return 0
	}
	return runCLI([]string{target, "-h"}, strings.NewReader(""), stdout, stderr)
}

func newFlagSet(name string, usage string, out io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("mtc "+name, flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() {
		_, _ = fmt.Fprintln(out, usage)
		fs.PrintDefaults()
	}
	return fs
}

func parseCommandFlags(fs *flag.FlagSet, args []string) (handled bool, code int) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return true, 0
		}
		return true, 1
	}
	return false, 0
}

func runGenCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("gen", "Usage: mtc gen [--schema <dir>] [--tables <dir>] [--check-imports] [featuresDir [serviceDir]]", stderr)
	schemaDir := fs.String("schema", "", "emit the core schema for sqlc in the store directory")
	tablesDir := fs.String("tables", "", "generate table handles from the store directory")
	checkImports := fs.Bool("check-imports", false, "check generated-only imports without generating files")
	if done, code := parseCommandFlags(fs, args); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	root, err := os.Getwd()
	if err == nil {
		err = checkGeneratedImports(context.Background(), root)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if *checkImports {
		return 0
	}
	if *schemaDir != "" {
		if err := emitCoreSchema(*schemaDir); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *tablesDir != "" {
		modulePath, _, err := consumer(*tablesDir)
		if err == nil {
			err = generateTables(*tablesDir, modulePath)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	features, service := "features", "service"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	if fs.NArg() > 1 {
		service = fs.Arg(1)
	}
	if err := generate(features, service); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runInitCommand(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "agent" {
		fs := newFlagSet("init agent", "Usage: mtc init agent [--detect] [--agent <csv>] [--uninstall] [--dry-run] [--force] [--json]", stderr)
		detect := fs.Bool("detect", false, "detect installed local coding agents and print status table")
		agents := fs.String("agent", "repo", "comma-separated list of targets (repo, claude, codex, cursor, opencode, gemini, all)")
		uninstall := fs.Bool("uninstall", false, "cleanly remove mtc MCP server entry from configs")
		dryRun := fs.Bool("dry-run", false, "preview actions without modifying files")
		force := fs.Bool("force", false, "overwrite AGENTS.md / .mcp.json when targeting repo")
		asJSON := fs.Bool("json", false, "emit deterministic JSON report")

		if done, code := parseCommandFlags(fs, args[1:]); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}

		homeDir, err := os.UserHomeDir()
		if err != nil {
			homeDir = ""
		}

		if *detect {
			detected := DetectLocalAgents(homeDir)
			if *asJSON {
				b, _ := json.MarshalIndent(detected, "", "  ")
				_, _ = fmt.Fprintln(stdout, string(b))
				return 0
			}
			var list []string
			for k, v := range detected {
				if v {
					list = append(list, k)
				}
			}
			_, _ = fmt.Fprintf(stdout, "Detected agents: %s\n", strings.Join(list, ", "))
			return 0
		}

		root, err := os.Getwd()
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}

		opts := InitAgentOptions{
			Root:      root,
			HomeDir:   homeDir,
			Agents:    *agents,
			Uninstall: *uninstall,
			DryRun:    *dryRun,
			Force:     *force,
		}

		res, err := ManageAgentHarness(opts)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}

		if *asJSON {
			b, _ := json.MarshalIndent(res, "", "  ")
			_, _ = fmt.Fprintln(stdout, string(b))
		} else {
			if err := writeManageAgentText(stdout, res); err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 1
			}
		}
		return 0
	}

	fs := newFlagSet("init", "Usage: mtc init <module-path> [--dir .] [--mtc-version "+cliVersion+"] [--force]\n       mtc init agent [--force]", stderr)
	dir := fs.String("dir", ".", "target directory for the new service")
	ver := fs.String("mtc-version", cliVersion, "mtc module version to pin in go.mod")
	force := fs.Bool("force", false, "overwrite existing files")
	if done, code := parseCommandFlags(fs, reorderFlags(args, map[string]bool{"dir": true, "mtc-version": true})); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return 1
	}
	res, err := initProject(InitProjectOptions{
		Module:     fs.Arg(0),
		MTCVersion: *ver,
		Dir:        *dir,
		Force:      *force,
	})
	if err == nil {
		err = writeInitProjectText(stdout, res)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

type checkGateResult struct {
	Gate     string `json:"gate"`
	Status   string `json:"status"` // pass, fail, skipped
	Summary  string `json:"summary"`
	Findings int    `json:"findings,omitempty"`
}

type checkReceipt struct {
	FeaturesAudited  int `json:"featuresAudited"`
	GeneratedFiles   int `json:"generatedFiles"`
	GeneratedLines   int `json:"generatedLines"`
	MigrationFiles   int `json:"migrationFiles"`
	TestFilesChecked int `json:"testFilesChecked"`
	GatesPassed      int `json:"gatesPassed"`
	GatesTotal       int `json:"gatesTotal"`
}
type checkReport struct {
	FailOn  string            `json:"failOn"`
	Passed  bool              `json:"passed"`
	Gates   []checkGateResult `json:"gates"`
	Receipt *checkReceipt     `json:"receipt,omitempty"`
}

func runCheckCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check", "Usage: mtc check [--fail-on ERROR|HIGH|WARNING|INFO] [--json] [featuresDir]", stderr)
	failOn := fs.String("fail-on", "ERROR", "minimum finding severity that fails the check (ERROR, HIGH, WARNING, INFO)")
	asJSON := fs.Bool("json", false, "emit deterministic check report as JSON")
	if done, code := parseCommandFlags(fs, args); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	sev := strings.ToUpper(strings.TrimSpace(*failOn))
	switch sev {
	case "ERROR", "HIGH", "WARNING", "INFO":
	default:
		_, _ = fmt.Fprintf(stderr, "mtc check: invalid --fail-on %q (want ERROR, HIGH, WARNING, or INFO)\n", *failOn)
		return 1
	}
	features := "features"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	root, err := os.Getwd()
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	report, err := evaluateCheckGates(root, features, sev)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	receipt := report.Receipt
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
	} else {
		for _, g := range report.Gates {
			mark := "PASS"
			switch g.Status {
			case "fail":
				mark = "FAIL"
			case "skipped":
				mark = "SKIP"
			}
			_, _ = fmt.Fprintf(stdout, "[%s] %-11s %s\n", mark, g.Gate, g.Summary)

		}
		_, _ = fmt.Fprintf(stdout, "\nReceipt: %d features audited | %d generated boilerplate lines (%d files) | %d migrations | %d test files | %d/%d gates passed\n", receipt.FeaturesAudited, receipt.GeneratedLines, receipt.GeneratedFiles, receipt.MigrationFiles, receipt.TestFilesChecked, receipt.GatesPassed, receipt.GatesTotal)
	}
	if !report.Passed {
		return 2
	}
	return 0
}

func countAuditFindingsAtOrAbove(report AuditReport, threshold string) int {
	rank := func(s string) int {
		switch strings.ToUpper(strings.TrimSpace(s)) {
		case "ERROR", "CRITICAL":
			return 4
		case "HIGH":
			return 3
		case "WARNING", "WARN", "MEDIUM":
			return 2
		case "INFO", "LOW":
			return 1
		default:
			return 0
		}
	}
	minRank := rank(threshold)
	count := 0
	for _, entry := range report.TrustedBase {
		if rank(entry.Severity) >= minRank {
			count++
		}
	}
	return count
}

// reorderFlags moves flag tokens ahead of positional args so both
// `mtc add --dry-run guard` and `mtc add guard --dry-run` work with stdlib flag.FlagSet.
func reorderFlags(args []string, takesValue map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			if !strings.Contains(name, "=") && takesValue[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, arg)
	}
	return append(flags, pos...)
}

func runAuditCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("audit", "Usage: mtc audit [--json] [featuresDir]", stderr)
	asJSON := fs.Bool("json", false, "emit architecture and invariant audit as JSON")
	if done, code := parseCommandFlags(fs, args); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	features := "features"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	root, err := os.Getwd()
	if err == nil {
		err = checkGeneratedImports(context.Background(), root)
	}
	var report AuditReport
	if err == nil {
		report, _, err = buildAuditReport(root, features)
	}
	if err == nil {
		if *asJSON {
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			err = enc.Encode(report)
		} else {
			err = writeAuditText(stdout, report)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runLintCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("lint", "Usage: mtc lint [--json] [--fail-on ERROR|WARNING|INFO]", stderr)
	asJSON := fs.Bool("json", false, "emit migration lint report as JSON")
	failOn := fs.String("fail-on", "", "minimum finding severity to fail (ERROR, WARNING, INFO)")
	if done, code := parseCommandFlags(fs, args); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	root, err := os.Getwd()
	var report MigrationLintReport
	if err == nil {
		report, err = lintMigrations(root)
	}
	if err == nil {
		if *asJSON {
			err = writeMigrationLintJSON(stdout, report)
		} else {
			err = writeMigrationLintText(stdout, report)
		}
	}
	var failed bool
	if err == nil {
		failed, err = migrationLintFails(report, *failOn)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if failed {
		return 2
	}
	return 0
}

func runAnatomyCommand(args []string, stdout, stderr io.Writer) int {
	mode := "html"
	rest := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "html", "json", "diff":
			mode = args[0]
			rest = args[1:]
		case "-h", "--help":
		}
	}
	if mode == "diff" {
		fs := newFlagSet("anatomy diff", "Usage: mtc anatomy diff [--format md|json] [--fail-on <sev>] <before.json> <after.json>", stderr)
		format := fs.String("format", "md", "diff output format: md or json")
		failOn := fs.String("fail-on", "", "minimum new finding severity to fail")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		code, err := runAnatomyDiff(fs.Args(), *format, *failOn, stdout)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return code
	}
	fs := newFlagSet("anatomy", "Usage: mtc anatomy [html|json|diff] [--repo <url>] [--trace <spec>] [featuresDir]", stderr)
	repo := fs.String("repo", "", "base URL for clickable source links (https://...)")
	trace := fs.String("trace", "", "trace JSON path or comma-separated label=path pairs")
	if done, code := parseCommandFlags(fs, rest); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	features := "features"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	root, err := os.Getwd()
	if err == nil {
		err = checkGeneratedImports(context.Background(), root)
	}
	if err == nil && *repo != "" && !strings.HasPrefix(*repo, "https://") && !strings.HasPrefix(*repo, "http://") {
		err = errors.New("--repo must start with https:// or http://")
	}
	var model AnatomyModel
	if err == nil {
		model, err = buildAnatomy(root, features)
	}
	if err == nil {
		model.RepoURL = strings.TrimRight(*repo, "/")
	}
	if err == nil && *trace != "" {
		model.SampleTraces, err = loadAnatomyTraces(*trace)
	}
	if err == nil {
		if mode == "json" {
			err = writeAnatomyJSON(stdout, model)
		} else {
			err = writeAnatomyHTML(stdout, model)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runExportCommand(args []string, stdout, stderr io.Writer) int {
	usage := "Usage: mtc export <openapi|ts-client|blood|graph|slots|fuzz> [featuresDir...]"
	kind, rest, ok := splitSubcommand(args)
	if !ok {
		_, _ = fmt.Fprintln(stderr, usage)
		return 1
	}
	if kind == "-h" || kind == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	if kind == "fuzz" {
		return runExportFuzz(rest, stdout, stderr)
	}
	if kind == "blood" {
		return runExportBlood(rest, stdout, stderr)
	}
	fs := newFlagSet("export "+kind, "Usage: mtc export "+kind+" [featuresDir...]", stderr)
	if done, code := parseCommandFlags(fs, rest); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	features := "features"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	root, err := os.Getwd()
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	switch kind {
	case "slots":
		paths := fs.Args()
		if len(paths) == 0 {
			paths = []string{features}
		}
		manifest, err := slotsManifest(paths)
		if err == nil {
			err = json.NewEncoder(stdout).Encode(manifest)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "openapi":
		if err := checkGeneratedImports(context.Background(), root); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		doc, err := generateOpenAPI(root, features)
		if err == nil {
			err = writeOpenAPI(stdout, doc)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "ts-client":
		if err := checkGeneratedImports(context.Background(), root); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		out, err := generateTSClient(root, features)
		if err == nil {
			_, err = io.WriteString(stdout, out)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "graph":
		if err := checkGeneratedImports(context.Background(), root); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		_, items, err := buildAuditReport(root, features)
		if err == nil {
			err = writeTopologyMermaid(stdout, items)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "mtc export: unknown target %q (want openapi, ts-client, blood, graph, slots, or fuzz)\n", kind)
		return 1
	}
}

func runJourneyCommand(args []string, stdout, stderr io.Writer) int {
	usage := "Usage: mtc journey <audit|json|diff|manual|tla> [flags] [args...]"
	sub, rest, ok := splitSubcommand(args)
	if !ok {
		_, _ = fmt.Fprintln(stderr, usage)
		return 1
	}
	if sub == "-h" || sub == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	switch sub {
	case "diff":
		fs := newFlagSet("journey diff", "Usage: mtc journey diff [--format md|json] [--fail-on <sev>] <before.json> <after.json>", stderr)
		format := fs.String("format", "md", "diff output format: md or json")
		failOn := fs.String("fail-on", "", "minimum new finding severity to fail")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		code, err := runJourneyDiff(fs.Args(), *format, *failOn, stdout)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return code
	case "manual":
		fs := newFlagSet("journey manual", "Usage: mtc journey manual [--role <role>]", stderr)
		role := fs.String("role", "", "filter rendered manuals by role")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		root, err := os.Getwd()
		if err == nil {
			err = runJourneyManual(root, *role, stdout)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "tla":
		fs := newFlagSet("journey tla", "Usage: mtc journey tla [--out <dir>] [root]", stderr)
		outDir := fs.String("out", "", "output directory for .tla and .cfg files (empty writes to stdout)")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		root, err := os.Getwd()
		if err == nil {
			if fs.NArg() > 0 {
				root = fs.Arg(0)
			}
			err = runJourneyTLA(root, *outDir, stdout)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "audit", "json":
		fs := newFlagSet("journey "+sub, "Usage: mtc journey "+sub+" [--fail-on <sev>] [featuresDir]", stderr)
		failOn := fs.String("fail-on", "", "minimum finding severity to fail")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		features := "features"
		if fs.NArg() > 0 {
			features = fs.Arg(0)
		}
		root, err := os.Getwd()
		if err == nil {
			err = checkGeneratedImports(context.Background(), root)
		}
		var failed bool
		if err == nil {
			report, js, buildErr := buildJourneyReport(root, features)
			err = buildErr
			if err == nil {
				if sub == "json" {
					err = writeJourneysJSON(stdout, js, report)
				} else {
					err = writeJourneyAuditText(stdout, report)
					if err == nil {
						failed, err = journeyAuditFails(report, *failOn)
					}
				}
			}
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		if failed {
			return 2
		}
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "mtc journey: unknown subcommand %q (want audit, json, diff, manual, or tla)\n", sub)
		return 1
	}
}

func runReproCommand(args []string, stdout, stderr io.Writer) int {
	usage := "Usage: mtc repro <sql|ts|serve> [flags] <bundle.json...>"
	sub, rest, ok := splitSubcommand(args)
	if !ok {
		_, _ = fmt.Fprintln(stderr, usage)
		return 1
	}
	if sub == "-h" || sub == "--help" {
		_, _ = fmt.Fprintln(stdout, usage)
		return 0
	}
	switch sub {
	case "sql":
		fs := newFlagSet("repro sql", "Usage: mtc repro sql [--table-order a,b] [--on-conflict-nothing=true] <bundle.json>", stderr)
		tableOrder := fs.String("table-order", "", "comma-separated table insertion order (parent before child)")
		conflict := fs.Bool("on-conflict-nothing", true, "append ON CONFLICT DO NOTHING to inserts")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		if err := runReproSQL(fs.Args(), *tableOrder, *conflict, stdout); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "ts":
		fs := newFlagSet("repro ts", "Usage: mtc repro ts <bundle.json...>", stderr)
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		if err := runReproTS(fs.Args(), stdout); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "serve":
		fs := newFlagSet("repro serve", "Usage: mtc repro serve [--addr 127.0.0.1:8089] <bundle.json...>", stderr)
		addr := fs.String("addr", "127.0.0.1:8089", "listen address for local repro replay server")
		if done, code := parseCommandFlags(fs, rest); done {
			if code == 0 {
				fs.SetOutput(stdout)
				fs.Usage()
			}
			return code
		}
		if err := runReproServe(fs.Args(), *addr, stdout); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "mtc repro: unknown subcommand %q (want sql, ts, or serve)\n", sub)
		return 1
	}
}

func runAddCommand(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("add", "Usage: mtc add [satellite|list] [--dry-run]", stderr)
	dryRun := fs.Bool("dry-run", false, "print the go get command and wiring snippet without running go get")
	if done, code := parseCommandFlags(fs, reorderFlags(args, nil)); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	if fs.NArg() == 0 || fs.Arg(0) == "list" {
		_, _ = fmt.Fprintln(stdout, "Official Circle 2 satellites:")
		for _, s := range officialSatellites {
			_, _ = fmt.Fprintf(stdout, "  %-10s %-44s %s\n", s.Name, s.Module, s.Summary)
		}
		_, _ = fmt.Fprintln(stdout, "\nInstall with: mtc add <name> (or --dry-run to inspect wiring first)")
		return 0
	}
	want := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(fs.Arg(0))), "mtc-")
	var spec *satelliteSpec
	for i := range officialSatellites {
		if officialSatellites[i].Name == want {
			spec = &officialSatellites[i]
			break
		}
	}
	if spec == nil {
		names := make([]string, len(officialSatellites))
		for i, s := range officialSatellites {
			names[i] = s.Name
		}
		_, _ = fmt.Fprintf(stderr, "mtc add: unknown satellite %q (available: %s)\n", fs.Arg(0), strings.Join(names, ", "))
		return 1
	}
	pkg := spec.Module + "@latest"
	if *dryRun {
		_, _ = fmt.Fprintf(stdout, "go get %s\n", pkg)
	} else {
		if err := installOfficialSatellite(spec.Name, stdout, stderr); err != nil {
			_, _ = fmt.Fprintf(stderr, "mtc add: go get %s failed: %v\n", pkg, err)
			return 1
		}
	}
	_, _ = fmt.Fprintf(stdout, "\nSeam: %s\n\nWiring:\n%s\n", spec.Seam, spec.Snippet)
	return 0
}

func installOfficialSatellite(name string, stdout, stderr io.Writer) error {
	ctx := context.Background()
	var cmd *exec.Cmd
	switch name {
	case "guard":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-guard@latest")
	case "coalesce":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-coalesce@latest")
	case "auth":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-auth@latest")
	case "approvals":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-approvals@latest")
	case "realtime":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-realtime@latest")
	case "graphql":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-graphql@latest")
	case "grpc":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-grpc@latest")
	case "blob":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-blob@latest")
	case "kafka":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-kafka@latest")
	case "pubsub":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-pubsub@latest")
	case "rag":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-rag@latest")
	case "sim":
		cmd = exec.CommandContext(ctx, "go", "get", "github.com/everything-dies/mtc-sim@latest")
	default:
		return fmt.Errorf("unknown satellite %q", name)
	}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	return cmd.Run()
}

func runMCPCommand(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("mcp", "Usage: mtc mcp [featuresDir]", stderr)
	if done, code := parseCommandFlags(fs, args); done {
		if code == 0 {
			fs.SetOutput(stdout)
			fs.Usage()
		}
		return code
	}
	features := "features"
	if fs.NArg() > 0 {
		features = fs.Arg(0)
	}
	root, err := os.Getwd()
	if err == nil {
		err = serveMCP(root, features, stdin, stdout)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func closestCommand(input string, candidates []string) string {
	input = strings.ToLower(strings.TrimSpace(input))
	best, bestDist := "", 3
	for _, c := range candidates {
		if strings.HasPrefix(c, input) || strings.HasPrefix(input, c) {
			return c
		}
		if d := levenshtein(input, c); d < bestDist {
			best, bestDist = c, d
		}
	}
	return best
}

func levenshtein(a, b string) int {
	if len(a) == 0 {
		return len(b)
	}
	if len(b) == 0 {
		return len(a)
	}
	prev := make([]int, len(b)+1)
	curr := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		curr[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			curr[j] = min(prev[j]+1, curr[j-1]+1, prev[j-1]+cost)
		}
		prev, curr = curr, prev
	}
	return prev[len(b)]
}

func countGeneratedBoilerplate(root string) (files, lines int) {
	var toRead []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "node_modules" {
				return fs.SkipDir
			}
			return nil
		}
		name := d.Name()
		if name == "zz_generated.go" || strings.HasSuffix(name, "_gen.go") {
			rel, _ := filepath.Rel(root, path)
			toRead = append(toRead, rel)
		}
		return nil
	})

	rootHandle, err := os.OpenRoot(root)
	if err == nil {
		defer func() { _ = rootHandle.Close() }()
		for _, rel := range toRead {
			files++
			b, rErr := rootHandle.ReadFile(filepath.Clean(rel))
			if rErr == nil {
				lines += bytes.Count(b, []byte{'\n'})
				if len(b) > 0 && !bytes.HasSuffix(b, []byte{'\n'}) {
					lines++
				}
			}
		}
	}
	return
}
func evaluateCheckGates(root, features, sev string) (checkReport, error) {
	report := checkReport{FailOn: sev, Passed: true}
	receipt := &checkReceipt{}
	report.Receipt = receipt
	receipt.GeneratedFiles, receipt.GeneratedLines = countGeneratedBoilerplate(root)

	// Gate 1: Generated-only import boundary.
	if err := checkGeneratedImports(context.Background(), root); err != nil {
		report.Passed = false
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "imports",
			Status:  "fail",
			Summary: err.Error(),
		})
	} else {
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "imports",
			Status:  "pass",
			Summary: "generated-only import boundaries clean",
		})
	}

	// Gate 2: Architecture, invariant, and Trusted-Base audit.
	auditRep, _, auditErr := buildAuditReport(root, features)
	if auditErr != nil {
		report.Passed = false
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "audit",
			Status:  "fail",
			Summary: auditErr.Error(),
		})
	} else {
		auditFails := countAuditFindingsAtOrAbove(auditRep, sev)
		receipt.FeaturesAudited = auditRep.Features
		status := "pass"
		if auditFails > 0 {
			status = "fail"
			report.Passed = false
		}
		report.Gates = append(report.Gates, checkGateResult{
			Gate:     "audit",
			Status:   status,
			Summary:  fmt.Sprintf("%d features audited, %d trusted-base entries (%d at >=%s)", auditRep.Features, len(auditRep.TrustedBase), auditFails, sev),
			Findings: len(auditRep.TrustedBase),
		})
	}

	// Gate 3: PostgreSQL 17 zero-downtime migration lint (optional if no store/migrations).
	migDir := filepath.Join(root, "store", "migrations")
	if info, statErr := os.Stat(migDir); statErr != nil || !info.IsDir() {
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "migrations",
			Status:  "skipped",
			Summary: "store/migrations not present",
		})
	} else {
		migRep, migErr := lintMigrations(root)
		if migErr != nil {
			report.Passed = false
			report.Gates = append(report.Gates, checkGateResult{
				Gate:    "migrations",
				Status:  "fail",
				Summary: migErr.Error(),
			})
		} else {
			migFailOn := sev
			if migFailOn == "HIGH" {
				migFailOn = "ERROR"
			}
			failed, failErr := migrationLintFails(migRep, migFailOn)
			if failErr != nil {
				return report, failErr
			}
			status := "pass"
			if failed {
				status = "fail"
				report.Passed = false
			}
			receipt.MigrationFiles = migRep.FilesChecked
			report.Gates = append(report.Gates, checkGateResult{
				Gate:     "migrations",
				Status:   status,
				Summary:  fmt.Sprintf("%d files checked, %d findings", migRep.FilesChecked, len(migRep.Findings)),
				Findings: len(migRep.Findings),
			})
		}
	}

	// Gate 4: Opt-in Business Journeys audit (optional if no journeys/).
	journeysDir := filepath.Join(root, "journeys")
	if info, statErr := os.Stat(journeysDir); statErr != nil || !info.IsDir() {
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "journeys",
			Status:  "skipped",
			Summary: "journeys/ not present",
		})
	} else {
		jRep, js, jErr := buildJourneyReport(root, features)
		if jErr != nil {
			report.Passed = false
			report.Gates = append(report.Gates, checkGateResult{
				Gate:    "journeys",
				Status:  "fail",
				Summary: jErr.Error(),
			})
		} else {
			jFailOn := sev
			if jFailOn == "HIGH" {
				jFailOn = "ERROR"
			}
			failed, failErr := journeyAuditFails(jRep, jFailOn)
			if failErr != nil {
				return report, failErr
			}
			status := "pass"
			if failed {
				status = "fail"
				report.Passed = false
			}
			report.Gates = append(report.Gates, checkGateResult{
				Gate:     "journeys",
				Status:   status,
				Summary:  fmt.Sprintf("%d journeys audited, %d diagnostics", len(js), len(jRep.Diagnostics)),
				Findings: len(jRep.Diagnostics),
			})
		}
	}

	// Gate 5: Test Hygiene
	thRep, thErr := checkTestHygiene(root)
	receipt.TestFilesChecked = thRep.FilesChecked
	if thErr != nil {
		report.Passed = false
		report.Gates = append(report.Gates, checkGateResult{
			Gate:    "test-hygiene",
			Status:  "fail",
			Summary: thErr.Error(),
		})
	} else {
		status := "pass"
		if len(thRep.Findings) > 0 && (sev == "WARNING" || sev == "INFO") {
			status = "fail"
			report.Passed = false
		}
		report.Gates = append(report.Gates, checkGateResult{
			Gate:     "test-hygiene",
			Status:   status,
			Summary:  fmt.Sprintf("%d test files checked, %d warnings, %d suppressed", thRep.FilesChecked, thRep.Warnings, thRep.Suppressed),
			Findings: len(thRep.Findings),
		})
	}

	receipt.GatesTotal = len(report.Gates)
	for _, g := range report.Gates {
		if g.Status == "pass" || g.Status == "skipped" {
			receipt.GatesPassed++
		}
	}

	return report, nil
}
