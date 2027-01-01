// Command mtc checks each feature's contracts
// against the vocabulary and writes the feature's zz_generated.go; for a feature without contracts it writes a
// contracts.go to fill in. Then it writes service/zz_generated.go, the service with every feature.
//
//	go tool mtc [features directory] [service directory]
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/mod/modfile"

	"github.com/everything-dies/mechanization-takes-command/internal/documents"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

func main() {
	flag.CommandLine.Usage = func() { writeRootHelp(os.Stdout) }
	os.Exit(runMainFlagSet(flag.CommandLine, os.Stdin, os.Stdout, os.Stderr))
}

func runLegacyFlags(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("mtc", flag.ContinueOnError)
	fs.SetOutput(stderr)
	return runLegacyWithFlagSet(fs, args, stdin, stdout, stderr)
}

func runMainFlagSet(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer) int {
	return runLegacyWithFlagSet(fs, nil, stdin, stdout, stderr)
}

func runLegacyWithFlagSet(fs *flag.FlagSet, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	slots := fs.Bool("slots", false, "print the vocabulary manifest without generating files")
	audit := fs.Bool("audit", false, "print an architecture and invariant audit without generating files")
	auditJSON := fs.Bool("audit-json", false, "print the architecture and invariant audit as JSON without generating files")
	graph := fs.Bool("graph", false, "print a Mermaid topology graph of features, guards, services, and outbox sinks")
	openapi := fs.Bool("openapi", false, "emit an OpenAPI 3.1 JSON specification from feature.json and Go contract types")
	anatomy := fs.Bool("anatomy", false, "emit a self-contained interactive HTML system anatomy explorer")
	anatomyJSON := fs.Bool("anatomy-json", false, "emit the deterministic system anatomy model as JSON")
	anatomyRepo := fs.String("anatomy-repo", "", "base URL for clickable source links (e.g. https://github.com/org/repo/blob/main)")
	journeysJSON := fs.Bool("journeys-json", false, "emit journeys and audit as JSON")
	journeyAudit := fs.Bool("journey-audit", false, "audit journeys")
	journeyDiff := fs.Bool("journey-diff", false, "compare journey snapshots")
	journeyManual := fs.Bool("journey-manual", false, "render journey manuals")
	journeyTla := fs.Bool("journey-tla", false, "render journey TLA+ specifications")
	journeyRole := fs.String("journey-role", "", "filter manuals by role")
	anatomyDiff := fs.Bool("anatomy-diff", false, "compare two anatomy snapshots")
	diffFormat := fs.String("diff-format", "md", "anatomy diff format: md or json")
	failOn := fs.String("fail-on", "", "minimum new finding severity to fail")
	anatomyTrace := fs.String("anatomy-trace", "", "trace JSON path or comma-separated label=path pairs")
	lintMigrationsFlag := fs.Bool("lint-migrations", false, "check store/migrations SQL for zero-downtime PostgreSQL 17 hazards")
	lintMigrationsJSON := fs.Bool("lint-migrations-json", false, "emit migration lint report as JSON")
	reproTS := fs.Bool("repro-ts", false, "emit a strict TypeScript createReproFetch mock fixture from sanitized bundles")
	reproSQL := fs.Bool("repro-sql", false, "emit deterministic PostgreSQL seed SQL from a sanitized repro bundle")
	reproTableOrder := fs.String("repro-table-order", "", "comma-separated table insertion order for -repro-sql")
	reproConflict := fs.Bool("repro-on-conflict-nothing", true, "append ON CONFLICT DO NOTHING to -repro-sql inserts")
	reproServe := fs.Bool("repro-serve", false, "serve sanitized repro bundles for frontend debugging")
	reproAddr := fs.String("repro-addr", "127.0.0.1:8089", "listen address for -repro-serve")
	tsClient := fs.Bool("ts-client", false, "emit a zero-dependency strict TypeScript client from feature.json and Go contract types")
	fuzzHarness := fs.Bool("fuzz-harness", false, "emit a fuzz harness for feature contracts")
	mcpFlag := fs.Bool("mcp", false, "serve the read/inspect/verify MCP oracle over stdio (JSON-RPC 2.0)")
	initAgent := fs.Bool("init-agent", false, "scaffold AGENTS.md and .mcp.json consumer harness files")
	initProjectFlag := fs.String("init", "", "scaffold a new mtc consumer service with the given Go module path")
	initDir := fs.String("init-dir", ".", "target directory for -init")
	mtcVersion := fs.String("mtc-version", cliVersion, "mtc module version for -init")
	force := fs.Bool("force", false, "overwrite existing files when used with -init-agent or -init")
	emit := fs.String("schema", "", "emit the core schema for sqlc in the store directory")
	schema := fs.String("tables", "", "generate table handles from the store directory")
	check := fs.Bool("check-imports", false, "check generated-only imports")
	if fs == flag.CommandLine {
		flag.Parse()
		if fs.NFlag() == 0 && fs.NArg() > 0 {
			return runCLI(fs.Args(), stdin, stdout, stderr)
		}
	} else if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 1
	}
	if !*fuzzHarness && !*reproSQL && !*reproTS && !*reproServe && !*slots && !*anatomyDiff && !*journeyDiff && !*lintMigrationsFlag && !*lintMigrationsJSON && !*mcpFlag && !*initAgent && *initProjectFlag == "" {
		root, err := os.Getwd()
		if err == nil {
			err = checkGeneratedImports(context.Background(), root)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		if *check {
			return 0
		}
	}
	if *reproSQL || *reproTS || *reproServe {
		var err error
		switch {
		case *reproSQL:
			err = runReproSQL(fs.Args(), *reproTableOrder, *reproConflict, stdout)
		case *reproTS:
			err = runReproTS(fs.Args(), stdout)
		default:
			err = runReproServe(fs.Args(), *reproAddr, stdout)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *initProjectFlag != "" {
		opts := InitProjectOptions{Module: *initProjectFlag, MTCVersion: *mtcVersion, Dir: *initDir, Force: *force}
		res, err := initProject(opts)
		if err == nil {
			err = writeInitProjectText(stdout, res)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *initAgent {
		root, err := os.Getwd()
		var res InitAgentResult
		if err == nil {
			res, err = initAgentHarness(root, *force)
		}
		if err == nil {
			err = writeInitAgentText(stdout, res)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *mcpFlag {
		root, err := os.Getwd()
		features := "features"
		if fs.NArg() > 0 {
			features = fs.Arg(0)
		}
		if err == nil {
			err = serveMCP(root, features, stdin, stdout)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *lintMigrationsFlag || *lintMigrationsJSON {
		root, err := os.Getwd()
		var report MigrationLintReport
		if err == nil {
			report, err = lintMigrations(root)
		}
		if err == nil {
			if *lintMigrationsJSON {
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
	if *journeyDiff {
		code, err := runJourneyDiff(fs.Args(), *diffFormat, *failOn, stdout)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return code
	}
	if *journeysJSON || *journeyAudit || *journeyManual || *journeyTla {
		root, err := os.Getwd()
		features := "features"
		if fs.NArg() > 0 {
			features = fs.Arg(0)
		}
		var failed bool
		if err == nil {
			switch {
			case *journeyManual:
				err = runJourneyManual(root, *journeyRole, stdout)
			case *journeyTla:
				err = runJourneyTLA(root, "", stdout)
			default:
				report, js, buildErr := buildJourneyReport(root, features)
				err = buildErr
				if err == nil {
					if *journeysJSON {
						err = writeJourneysJSON(stdout, js, report)
					} else {
						err = writeJourneyAuditText(stdout, report)
						if err == nil {
							failed, err = journeyAuditFails(report, *failOn)
						}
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
	}
	if *anatomyDiff {
		code, err := runAnatomyDiff(fs.Args(), *diffFormat, *failOn, stdout)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return code
	}
	if *emit != "" {
		if err := emitCoreSchema(*emit); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *schema != "" {
		modulePath, _, err := consumer(*schema)
		if err == nil {
			err = generateTables(*schema, modulePath)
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
	if *anatomy || *anatomyJSON {
		root, err := os.Getwd()
		if *anatomyRepo != "" && !strings.HasPrefix(*anatomyRepo, "https://") && !strings.HasPrefix(*anatomyRepo, "http://") {
			err = errors.New("-anatomy-repo must start with https:// or http://")
		}
		var model AnatomyModel
		if err == nil {
			model, err = buildAnatomy(root, features)
		}
		if err == nil {
			model.RepoURL = strings.TrimRight(*anatomyRepo, "/")
		}
		if err == nil && *anatomyTrace != "" {
			model.SampleTraces, err = loadAnatomyTraces(*anatomyTrace)
		}
		if err == nil {
			if *anatomyJSON {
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
	if *tsClient {
		root, err := os.Getwd()
		var out string
		if err == nil {
			out, err = generateTSClient(root, features)
		}
		if err == nil {
			_, err = io.WriteString(stdout, out)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *fuzzHarness {
		return runExportFuzz(fs.Args(), stdout, stderr)
	}
	if *openapi {
		root, err := os.Getwd()
		var doc openAPIDocument
		if err == nil {
			doc, err = generateOpenAPI(root, features)
		}
		if err == nil {
			err = writeOpenAPI(stdout, doc)
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *audit || *auditJSON || *graph {
		root, err := os.Getwd()
		var report AuditReport
		var items []auditedFeature
		if err == nil {
			report, items, err = buildAuditReport(root, features)
		}
		if err == nil {
			switch {
			case *auditJSON:
				enc := json.NewEncoder(stdout)
				enc.SetIndent("", "  ")
				err = enc.Encode(report)
			case *graph:
				err = writeTopologyMermaid(stdout, items)
			default:
				err = writeAuditText(stdout, report)
			}
		}
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if *slots {
		paths := fs.Args()
		if len(paths) == 0 {
			paths = []string{features}
		}
		manifest, err := slotsManifest(paths)
		if err == nil {
			err = json.NewEncoder(stdout).Encode(manifest)
		}
		if err != nil {
			// A diagnostic write failure cannot change the exit status.
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if fs.NArg() > 1 {
		service = fs.Arg(1)
	}
	if err := generate(features, service); err != nil {
		// A diagnostic write failure cannot change the exit status.
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// ---- feature.json ---------------------------------------------------------------------------------------------

// Feature is one feature.json.
type Feature struct {
	Kind                 string              `json:"kind"`  // http (the default), saga, consumer, projection, schedule, flow
	Route                string              `json:"route"` // "POST /tariff-approvals/{id}"
	Roles                []string            `json:"roles"`
	Status               int                 `json:"status"`
	Resource             *Resource           `json:"resource"`
	ReadOnly             *bool               `json:"readonly"`
	Scan                 int                 `json:"scan"`
	Flags                []string            `json:"flags"`
	Restrict             bool                `json:"restrict"`
	Work                 string              `json:"work"` // steps (the default), apply, claim, process, list, ask
	List                 *List               `json:"list"`
	Cache                *Cache              `json:"cache"`
	AllowedClasses       []string            `json:"allowedClasses"`
	MaxClass             string              `json:"maxClass"`
	Access               string              `json:"access"`
	AccessAudit          bool                `json:"accessAudit"`
	AccessAuditMandatory bool                `json:"accessAuditMandatory"`
	DenyAgents           bool                `json:"denyAgents"`
	DenyDelegated        bool                `json:"denyDelegated"`
	RequireMFA           bool                `json:"requireMFA"`
	MaxAuthAge           string              `json:"maxAuthAge"`
	Isolation            string              `json:"isolation"`
	Retries              *int                `json:"retries"`
	Idempotent           bool                `json:"idempotent"`
	Auth                 *AuthSettings       `json:"auth"`
	Optional             bool                `json:"optional"`
	Allowance            *Allowance          `json:"allowance"`
	Capacity             *Capacity           `json:"capacity"`
	Fanout               string              `json:"fanout"`
	Tracked              *Tracked            `json:"tracked"`
	Replay               *Replay             `json:"replay"`
	Calls                map[string]Policy   `json:"calls"`
	Deadline             string              `json:"deadline"`
	Steps                []SagaStep          `json:"steps"`
	Topic                string              `json:"topic"`
	Ingress              Ingress             `json:"ingress"`
	Attempts             int                 `json:"attempts"`
	Mode                 string              `json:"mode"`
	Concurrency          *int                `json:"concurrency"`
	View                 string              `json:"view"`
	Tenant               *TenantSource       `json:"tenant"`
	Shared               []string            `json:"shared"`
	Permission           string              `json:"permission"`
	Environments         []string            `json:"environments"`     // environments where the route can run
	RegionSwitch         bool                `json:"regionSwitch"`     // requires a regional feature switch
	SkipMissingQueue     bool                `json:"skipMissingQueue"` // makes the topic optional at start-up
	Request              *RequestSettings    `json:"request"`
	Response             *ResponseSettings   `json:"response"`
	Trigger              string              `json:"trigger"`
	Cron                 string              `json:"cron"`
	Interval             string              `json:"interval"`
	Scope                string              `json:"scope"`
	Task                 string              `json:"task"` // run, ensure, sweep, poll or refresh
	Lock                 *ScheduleLock       `json:"lock"`
	Source               *SweepSource        `json:"source"`
	PageSize             int                 `json:"pageSize"`
	Age                  string              `json:"age"`
	Publish              map[string][]string `json:"publish"`
	Audit                AuditDeclaration    `json:"audit"`
	Routes               FlowRoutes          `json:"routes"`
	Completion           FlowCompletion      `json:"completion"`
	CallbackAuth         *FlowCallbackAuth   `json:"callbackAuth"`
	CallbackFile         *FlowCallbackFile   `json:"callbackFile"`
	MaxAge               string              `json:"maxAge"`
	Dispatch             FlowDispatch        `json:"dispatch"`
	Retain               string              `json:"retain"`
	StateVersion         int                 `json:"stateVersion"`
	Guard                *Guard              `json:"guard"`
	Review               *FlowReview         `json:"review"`

	Files     map[string]FileGrant `json:"files"`
	File      *FileImport          `json:"file"`
	Exclusive string               `json:"exclusive"`

	name           string // the folder
	modulePath     string
	prepare        bool
	processResult  bool
	beginRead      bool
	fileBuckets    []string
	usesServices   bool
	replayAttempts int
	publishCatalog sinkCatalog
}

// FileImport declares the event field, format and limits for an object import.
type FileImport struct {
	Bucket   string `json:"bucket"`
	Name     string `json:"name"`
	Format   string `json:"format"`
	MaxBytes int64  `json:"maxBytes"`
	MaxRows  int    `json:"maxRows"`

	field string
}

// FileGrant is a feature's mode and size limit for one bucket.
type FileGrant struct {
	Mode  string `json:"mode"`
	Limit int64  `json:"limit"`
}

type AuthSettings struct {
	Kind    *string `json:"kind"`
	MaxSkew *string `json:"maxSkew"`
}

func (auth *AuthSettings) kind() string {
	if auth != nil && auth.Kind != nil {
		return *auth.Kind
	}
	return "bearer"
}

func (auth *AuthSettings) maxSkew() string {
	if auth != nil && auth.MaxSkew != nil {
		return *auth.MaxSkew
	}
	return "5m"
}

// TenantSource declares where a feature gets its tenant scope.
type TenantSource struct {
	From  string `json:"from"`
	Param string `json:"param"`
}

type Allowance struct {
	Rate  float64 `json:"rate"`
	Burst int     `json:"burst"`
}

type Capacity struct {
	Waiting int `json:"waiting"`
	Workers int `json:"workers"`
}

type Tracked struct {
	Route    string `json:"route"`
	Attempts int    `json:"attempts"`
	Timeout  string `json:"timeout"`
	Retain   string `json:"retain"`
}

type RequestSettings struct {
	Bucket    string   `json:"bucket"`
	Format    string   `json:"format"`
	FileField string   `json:"fileField"`
	MaxBytes  int64    `json:"maxBytes"`
	Accept    []string `json:"accept"`
}

type ResponseSettings struct {
	Format   string `json:"format"`
	MaxBytes int64  `json:"maxBytes"`
}

type Policy struct {
	Attempts int    `json:"attempts"`
	Base     string `json:"base"`
	Max      string `json:"max"`
	Timeout  string `json:"timeout"`
	Failures int    `json:"failures"`
	Cooldown string `json:"cooldown"`
}

type SagaStep struct {
	Name  string   `json:"name"`
	After []string `json:"after"`
	Calls string   `json:"calls"`
	Undo  bool     `json:"undo"`
}

type ScheduleLock struct {
	Min string `json:"min"`
	Max string `json:"max"`
}

var (
	routePattern  = regexp.MustCompile(`^(GET|POST|PUT|PATCH|DELETE) (/[A-Za-z0-9_./{}-]*)$`)
	paramPattern  = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	namePattern   = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	errorsInFiles = errors.New("the build stopped")
)

func read(path string, sharedTables []string) (*Feature, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	fields, err := declarationFields(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var declaration struct {
		Feature
		Files json.RawMessage `json:"files"`
	}
	if decodeErr := decoder.Decode(&declaration); decodeErr != nil {
		return nil, fmt.Errorf("%s: %w", path, decodeErr)
	}
	feature := &declaration.Feature
	feature.name = filepath.Base(filepath.Dir(path))
	if feature.Kind == "" {
		feature.Kind = "http"
	}
	if feature.Work == "" && (feature.Kind == "http") {
		feature.Work = "steps"
	}
	if declaration.Files != nil {
		files := json.NewDecoder(bytes.NewReader(declaration.Files))
		files.DisallowUnknownFields()
		if feature.Kind == "http" {
			err = files.Decode(&feature.fileBuckets)
		} else {
			err = files.Decode(&feature.Files)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: files: %w", path, err)
		}
	}
	problems := feature.check(fields, sharedTables)
	if feature.Audit.Action != "" && !feature.writes() {
		problems = append(problems, "audit requires a writing feature")
	}
	if slices.Contains(fields, "publish") && feature.Publish == nil {
		problems = append(problems, "publish must be an object")
	}
	root := filepath.Dir(filepath.Dir(filepath.Dir(path)))
	policy, policyErr := loadClassPolicy(root)
	if policyErr != nil {
		problems = append(problems, policyErr.Error())
	} else if policyErr = policy.check(feature); policyErr != nil {
		problems = append(problems, policyErr.Error())
	} else if allowed, err := policy.allowed(feature); err == nil {
		for _, class := range allowed {
			if slices.Contains(policy.Restricted, class) {
				feature.DenyDelegated = true
			}
		}
	}
	if file := feature.CallbackFile; feature.Kind == "flow" && feature.Completion.Mode == "callback" && file != nil && strings.TrimSpace(file.Bucket) != "" {
		catalogPath := filepath.Join(root, "buckets.json")
		var buckets map[string]json.RawMessage
		catalog, err := os.ReadFile(filepath.Clean(catalogPath))
		if err == nil {
			err = json.Unmarshal(catalog, &buckets)
		}
		if err != nil {
			problems = append(problems, fmt.Sprintf("callbackFile.bucket requires a valid buckets.json: %v", err))
		} else if _, found := buckets[file.Bucket]; !found {
			problems = append(problems, fmt.Sprintf("callbackFile.bucket %q is not declared in buckets.json", file.Bucket))
		}
	}
	if request := feature.Request; len(feature.fileBuckets) != 0 || request != nil && request.Bucket != "" {
		var buckets map[string]struct{ Scope string }
		catalogPath := filepath.Join(root, "buckets.json")
		catalog, err := os.ReadFile(filepath.Clean(catalogPath))
		if err == nil {
			err = json.Unmarshal(catalog, &buckets)
		}
		scope := "tenant"
		if feature.Tenant != nil && feature.Tenant.From == "none" {
			scope = "region"
		}
		checkBucket := func(field, name string) {
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s requires a valid buckets.json: %v", field, err))
			} else if buckets[name].Scope != scope {
				problems = append(problems, fmt.Sprintf("%s %q must be declared with scope %q in buckets.json", field, name, scope))
			}
		}
		if request != nil && request.Bucket != "" {
			checkBucket("request.bucket", request.Bucket)
		}
		for _, bucket := range feature.fileBuckets {
			checkBucket("files", bucket)
		}
	}
	for _, dependency := range slices.Sorted(maps.Keys(feature.Calls)) {
		if !slices.Contains(serviceNames(root), dependency) {
			problems = append(problems, fmt.Sprintf("calls names %q, which is not a dependency", dependency))
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%s:\n  - %s", path, strings.Join(problems, "\n  - "))
	}
	return feature, nil
}

// check finds every mistake in feature.json at once.
func (feature *Feature) check(fields []string, sharedTables []string) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if !namePattern.MatchString(feature.name) {
		add("the folder name %q must be lower case words joined by -", feature.name)
	}
	for _, field := range fields {
		switch {
		case !slices.Contains([]string{"maxClass", "allowedClasses", "access", "accessAudit", "accessAuditMandatory", "denyAgents", "denyDelegated", "requireMFA", "maxAuthAge"}, field) && !slices.Contains(fieldsByKind[feature.Kind], field) && fieldsByKind[feature.Kind] != nil:
			if (feature.Kind == "http" || feature.Kind == "saga") && slices.Contains([]string{"topic", "view", "attempts"}, field) {
				add("field %q does not apply to kind %q: topic, view and attempts are for consumers and projections", field, feature.Kind)
			} else {
				add("field %q does not apply to kind %q", field, feature.Kind)
			}
		case field == "files" && feature.Kind == "http":
			if feature.Work != "steps" || !feature.readOnly() || feature.Idempotent || feature.Tenant != nil && feature.Tenant.From == "none" {
				add("files requires tenant-scoped read-only steps without idempotency")
			}
			if len(feature.fileBuckets) == 0 {
				add("files must list at least one bucket")
			}
			for i, bucket := range feature.fileBuckets {
				if strings.TrimSpace(bucket) == "" || slices.Contains(feature.fileBuckets[:i], bucket) {
					add("files needs distinct nonempty bucket names")
				}
			}
		case field == "capacity" && feature.Work != "process":
			add("field %q only applies to work %q", field, "process")
		case field == "mode" && feature.Mode != "once" && feature.Mode != "latest":
			add("mode must be once or latest")
		case field == "concurrency" && (feature.Concurrency == nil || *feature.Concurrency < 0):
			add("concurrency must be a nonnegative whole number")
		case field == "fanout" && (feature.Fanout != "tenants" || feature.Tracked == nil || feature.Tenant == nil || feature.Tenant.From != "none"):
			add(`fanout requires "tenants" on a regional tracked process`)
		case field == "tracked" && feature.Work != "process":
			add("field %q only applies to work %q", field, "process")
		case field == "replay":
			if err := feature.checkReplay(); err != nil {
				add("%s", err)
			}
		case field == "replay.maxAge" && feature.Replay != nil && feature.Replay.MaxAge == nil:
			add("replay.maxAge must be a positive duration")
		case field == "list" && feature.Work != "list":
			add("field %q only applies to work %q", field, "list")
		case field == "cache":
			if err := feature.checkCache(); err != nil {
				add("%s", err)
			}
		case field == "isolation" && feature.Isolation != "serializable":
			add("isolation must be serializable")
		case field == "retries" && (feature.Isolation == "" || feature.Retries == nil || *feature.Retries < 0):
			add("retries requires serializable isolation and a nonnegative integer")
		case field == "auth" && feature.Auth == nil:
			add("auth must be an object")
		case field == "tenant" && feature.Tenant == nil:
			add("tenant must be an object with a from field")
		case field == "guard" && (feature.Guard == nil || feature.Guard.Row == ""):
			add("guard.row is required")
		case field == "guard.from" && feature.Guard.From != "contract":
			add(`guard.from must be "contract"`)
		case field == "guard.param" && slices.Contains(fields, "guard.from"):
			add("guard.param and guard.from are mutually exclusive")
		case feature.Work == "ask" && !slices.Contains([]string{"kind", "route", "roles", "status", "flags", "restrict", "work", "allowance", "calls", "auth", "tenant", "permission", "environments", "regionSwitch", "audit", "maxClass", "allowedClasses", "access", "accessAudit", "accessAuditMandatory", "denyAgents", "denyDelegated", "requireMFA", "maxAuthAge"}, field):
			add("field %q is not supported by work %q", field, "ask")
		}
	}
	if feature.Kind != "http" && feature.Kind != "flow" {
		if feature.RequireMFA {
			add("requireMFA requires an http or flow feature")
		}
		if feature.MaxAuthAge != "" {
			add("maxAuthAge requires an http or flow feature")
		}
	}
	if feature.MaxAuthAge != "" {
		if age, err := time.ParseDuration(feature.MaxAuthAge); err != nil || age <= 0 {
			add("maxAuthAge must be a positive duration")
		}
	}
	if feature.Environments != nil && len(feature.Environments) == 0 {
		add("environments must list at least one environment")
	}
	for _, environment := range feature.Environments {
		switch environment {
		case "local", "test", "staging", "prod":
		default:
			add("unknown environment %q", environment)
		}
	}
	shared := map[string]bool{}
	for _, table := range feature.Shared {
		if !slices.Contains(sharedTables, table) {
			add("shared table %q is not declared", table)
		} else if shared[table] {
			add("shared table %q is listed more than once", table)
		}
		shared[table] = true
	}
	params := map[string]bool{}
	switch feature.Kind {
	case "http", "saga", "flow":
		match := routePattern.FindStringSubmatch(feature.submitRoute())
		if match == nil {
			if feature.Kind != "flow" {
				add(`route must be a method and a path, like "POST /tariff-approvals/{id}"`)
			}
		} else {
			for _, each := range paramPattern.FindAllStringSubmatch(match[2], -1) {
				params[each[1]] = true
			}
		}
		if feature.Kind == "flow" {
			problems = append(problems, feature.flowProblems(fields)...)
		}
	case "consumer", "projection":
		if feature.Kind == "consumer" {
			if feature.File != nil {
				problems = append(problems, feature.fileProblems(slices.Contains(fields, "exclusive"))...)
			} else {
				if slices.Contains(fields, "file") {
					add("file must be an object")
				}
				if slices.Contains(fields, "exclusive") {
					add("exclusive requires file")
				}
				if slices.Contains(fields, "files") {
					add("files requires file")
				}
			}
		}
		kind := feature.Ingress.Kind
		if kind == "" {
			kind = "queue"
		}
		if kind != "queue" && kind != "push" {
			add("ingress.kind must be queue or push")
		}
		if kind == "push" {
			if feature.Ingress.Route == "" {
				add("push ingress needs a route")
			} else if !strings.HasPrefix(feature.Ingress.Route, "POST ") || !routePattern.MatchString(feature.Ingress.Route) {
				add(`ingress.route must be a POST route, like "POST /push/events"`)
			}
			if feature.SkipMissingQueue {
				add(`skipMissingQueue cannot be used with push ingress`)
			}
			if feature.Ingress.Protocol == "" {
				feature.Ingress.Protocol = "cloudevents"
			}
		}
		if feature.Topic == "" {
			add("a %s needs a topic", feature.Kind)
		}
		if feature.Kind == "projection" && feature.View == "" {
			add("a projection needs a view: the table of its read model")
		}
		if documents.Reserved(feature.View) {
			add("projection view %q is reserved for the runtime", feature.View)
		}
		if slices.Contains(sharedTables, feature.View) && !shared[feature.View] {
			add("write to shared table %q requires a shared declaration", feature.View)
		}
	case "schedule":
		deadline, deadlineError := time.ParseDuration(feature.Deadline)
		if deadlineError != nil || deadline <= 0 {
			add("a schedule needs a positive deadline, like \"2m\"")
		}
		if !slices.Contains([]string{"cron", "interval", "startup"}, feature.Trigger) {
			add("trigger must be cron, interval or startup")
		}
		if feature.Scope != "tenant" && feature.Scope != "region" {
			add("scope must be tenant or region")
		}
		if feature.Task != "run" && feature.Task != "ensure" && feature.Task != "sweep" && feature.Task != "poll" && feature.Task != "refresh" {
			add("task must be run, ensure, sweep, poll or refresh")
		}
		switch feature.Trigger {
		case "cron":
			if feature.Cron == "" || feature.Interval != "" {
				add("a cron trigger needs cron and no interval")
			}
		case "interval":
			if feature.Interval == "" || feature.Cron != "" {
				add("an interval trigger needs interval and no cron")
			}
		case "startup":
			if feature.Cron != "" || feature.Interval != "" || feature.Lock != nil {
				add("a startup trigger takes no cron, interval or lock")
			}
			if feature.Task != "run" && feature.Task != "ensure" {
				add("a startup trigger supports run or ensure")
			}
		}
		if feature.Task == "sweep" || feature.Task == "poll" || feature.Task == "refresh" {
			missingSource := feature.Task != "refresh" && (feature.Source == nil || feature.Source.Row == "")
			if feature.Trigger == "startup" || missingSource || feature.PageSize <= 0 {
				if feature.Task == "sweep" {
					add("a sweep needs a recurring trigger, source table and positive pageSize")
				} else {
					add("a poll or refresh needs a recurring trigger and positive pageSize")
				}
			}
			if feature.Task == "sweep" || feature.Task == "poll" {
				for _, problem := range feature.sweepProblems(fields, sharedTables) {
					add("%s", problem)
				}
			} else if feature.Scope != "tenant" {
				add("a paged refresh requires tenant scope")
			}
			if feature.Task == "refresh" && (feature.Source != nil || slices.Contains(fields, "source")) {
				add("source only applies to task sweep or poll")
			}
			if feature.Task == "refresh" && feature.PageSize > platform.MaxSweepPageSize {
				add("pageSize must not exceed %d", platform.MaxSweepPageSize)
			}
			if feature.Task != "sweep" && (feature.Age != "" || slices.Contains(fields, "age")) {
				add("age only applies to task sweep")
			}
		} else if feature.Source != nil || feature.PageSize != 0 || feature.Age != "" ||
			slices.Contains(fields, "source") || slices.Contains(fields, "pageSize") || slices.Contains(fields, "age") {
			add("source, pageSize and age only apply to task sweep")
		}
		if feature.Task == "ensure" && feature.Trigger != "startup" {
			add("ensure is only supported by a startup trigger")
		}
		if feature.Trigger != "startup" {
			if feature.Lock == nil {
				add("a recurring schedule needs lock min and max")
			} else {
				minimum, minError := time.ParseDuration(feature.Lock.Min)
				maximum, maxError := time.ParseDuration(feature.Lock.Max)
				if minError != nil || minimum < 0 {
					add("lock.min must be a nonnegative duration")
				}
				if maxError != nil || maximum <= 0 {
					add("lock.max must be a positive duration")
				}
				if minError == nil && maxError == nil && minimum >= maximum {
					add("lock.min must be less than lock.max")
				}
				if deadlineError == nil && maxError == nil && deadline >= maximum {
					add("deadline must be less than lock.max")
				}
			}
		}
	default:
		add("kind must be http, saga, consumer, projection, schedule or flow, not %q", feature.Kind)
	}
	for _, problem := range feature.tenantProblems(params) {
		add("%s", problem)
	}
	if feature.Permission == "read" && (feature.Kind == "saga" ||
		feature.Kind == "http" && (!feature.readOnly() || feature.Idempotent || (feature.Work != "steps" && feature.Work != "list" && feature.Work != "ask"))) {
		add("a writing route cannot require only read permission")
	}
	flags := map[string]bool{}
	for _, name := range feature.Flags {
		if flags[name] {
			add("flag %q is listed more than once", name)
		}
		flags[name] = true
	}
	if feature.Kind == "http" {
		if feature.Request != nil {
			if feature.Request.Format == "" {
				feature.Request.Format = "json"
			}
			switch feature.Request.Format {
			case "json":
				if feature.Request.MaxBytes < 0 {
					add("request.maxBytes must be positive")
				}
			case "multipart", "raw":
				if feature.Request.MaxBytes <= 0 {
					add("request.maxBytes must be positive for non-JSON requests")
				}
			default:
				add("request.format must be json, multipart or raw")
			}
			if feature.Tracked != nil && feature.Request.Format == "multipart" {
				if strings.TrimSpace(feature.Request.Bucket) == "" {
					add("tracked multipart requires request.bucket")
				}
			} else if feature.Request.Bucket != "" {
				add("request.bucket only applies to tracked multipart")
			}
			if feature.Request.FileField != "" && feature.Request.Format != "multipart" {
				add("request.fileField only applies to multipart requests")
			}
		}
		if feature.Response != nil {
			if feature.Response.Format == "" {
				feature.Response.Format = "json"
			}
			if feature.Response.Format != "json" && feature.Response.Format != "file" {
				add("response.format must be json or file")
			}
			if feature.Response.Format == "file" && feature.Response.MaxBytes <= 0 {
				add("response.maxBytes must be positive for file responses")
			}
			if feature.Response.Format == "file" && (feature.Optional || feature.Work == "process") {
				add("a file response cannot be optional or process work")
			}
		}
		if slices.Contains(fields, "scan") && (feature.Scan < 1 || feature.Scan == math.MaxInt) {
			add("scan must be a positive row limit")
		}
		switch feature.Work {
		case "steps", "apply", "claim", "process", "list", "ask":
		default:
			add("work must be steps, apply, claim, process, list or ask, not %q", feature.Work)
		}
		if feature.Work == "list" {
			if err := feature.List.check(); err != nil {
				add("%s", err)
			}
			if feature.Resource != nil || feature.Idempotent || feature.Optional {
				add("work \"list\" takes no resource, idempotent or optional")
			}
		}
		if feature.Isolation != "" && (slices.Contains(fields, "calls") || feature.Optional || feature.Work == "list") {
			add("isolation cannot be combined with calls, optional or list")
		}
		if (feature.Work == "apply" || feature.Work == "claim") && (feature.Resource == nil || (feature.Resource.Table == "" && feature.Resource.Row == "")) {
			add("work %q changes a resource: supply resource.table or resource.row and resource.param", feature.Work)
		}
		if feature.Work == "process" && (feature.Capacity == nil || feature.Capacity.Waiting < 1 || feature.Capacity.Workers < 1) {
			add("work \"process\" needs \"capacity\": {\"waiting\": n, \"workers\": n}")
		}
		if feature.Work == "process" && (feature.Resource != nil || feature.Optional || feature.Idempotent && feature.Tracked == nil) {
			add("work \"process\" takes no resource or optional; idempotency requires tracked work")
		}
		if feature.Tracked != nil {
			tracked := feature.Tracked
			deadline, timeoutError := time.ParseDuration(tracked.Timeout)
			retention, retentionError := time.ParseDuration(tracked.Retain)
			if tracked.Attempts < 1 || timeoutError != nil || deadline <= 0 || retentionError != nil || retention <= 0 {
				add("tracked attempts, timeout and retain must be positive")
			}
			if feature.readOnly() {
				add("tracked process requires a writable transaction")
			}
			if !strings.HasPrefix(tracked.Route, "GET ") || !routePattern.MatchString(tracked.Route) ||
				!slices.Contains(paramPattern.FindAllString(tracked.Route, -1), "{operation}") {
				add("tracked.route must be a GET route containing {operation}")
			}
			if feature.Status != 0 && feature.Status != 202 {
				add("tracked process success status must be 202")
			}
			if feature.Tenant != nil && feature.Tenant.From == "path" &&
				!slices.Contains(paramPattern.FindAllString(tracked.Route, -1), "{"+feature.Tenant.Param+"}") {
				add("tracked.route must use the same city path parameter as the submit route")
			}
			for _, param := range paramPattern.FindAllString(tracked.Route, -1) {
				if param != "{operation}" && !slices.Contains(paramPattern.FindAllString(feature.Route, -1), param) {
					add("tracked.route parameter %s must also appear in the submit route", param)
				}
			}
			if strings.Count(tracked.Route, "{operation}") != 1 {
				add("tracked.route must contain {operation} once")
			}
		}
		if feature.Work == "ask" && (feature.Resource != nil || feature.Idempotent || feature.Optional || feature.Isolation != "") {
			add("work \"ask\" takes no resource, idempotent, optional or isolation")
		}
		if feature.Optional && feature.Idempotent {
			add("an idempotent feature stores its answer, so it cannot be optional")
		}
	}
	if resource := feature.Resource; resource != nil {
		sources := []string{resource.Table, resource.Row, resource.View}
		sources = slices.DeleteFunc(sources, func(name string) bool { return name == "" })
		if len(sources) != 1 {
			add("resource needs exactly one of table, row or view")
		}
		for _, name := range []string{resource.Table, resource.View} {
			if documents.Reserved(name) {
				add("resource document %q is reserved for the runtime", name)
			}
		}
		for _, table := range []string{resource.Table, resource.Row} {
			if (feature.Work == "apply" || feature.Work == "claim") && slices.Contains(sharedTables, table) && !shared[table] {
				add("write to shared table %q requires a shared declaration", table)
			}
		}
		if !params[resource.Param] {
			add("resource.param %q is not a parameter of the route", resource.Param)
		}
	}
	if feature.Kind == "saga" {
		if _, err := time.ParseDuration(feature.Deadline); err != nil {
			add(`a saga needs a deadline, like "10s"`)
		}
		names := map[string]bool{}
		generatedNames := map[string]string{}
		for _, step := range feature.Steps {
			if !namePattern.MatchString(step.Name) || names[step.Name] {
				add("step %q needs a new lower-case name", step.Name)
			}
			names[step.Name] = true
			generatedName := "Step" + pascal(step.Name)
			if first := generatedNames[generatedName]; first != "" && first != step.Name {
				add("steps %q and %q share generated name %q", first, step.Name, generatedName)
			}
			generatedNames[generatedName] = step.Name
			if step.Calls != "" {
				add("step %q calls %q, which is not a dependency", step.Name, step.Calls)
			}
		}
		for _, step := range feature.Steps {
			for _, first := range step.After {
				if !names[first] {
					add("step %q comes after %q, which is not a step", step.Name, first)
				}
			}
		}
		if len(feature.Steps) == 0 {
			add("a saga needs steps")
		}
	}
	for _, dependency := range slices.Sorted(maps.Keys(feature.Calls)) {
		policy := feature.Calls[dependency]
		if policy.Attempts < 0 || policy.Failures < 0 {
			add("calls.%s: attempts and failures must be nonnegative", dependency)
		}
		for _, each := range []string{policy.Base, policy.Max, policy.Timeout, policy.Cooldown} {
			if each == "" {
				continue
			}
			if _, err := time.ParseDuration(each); err != nil {
				add("calls.%s: %q is not a duration, like \"100ms\"", dependency, each)
			}
		}
	}
	if allowance := feature.Allowance; allowance != nil && (allowance.Rate <= 0 || allowance.Burst < 1) {
		add("allowance needs a rate above 0 and a burst of 1 or more")
	}
	return problems
}

func (feature *Feature) writes() bool {
	switch feature.Kind {
	case "http":
		return !feature.readOnly()
	case "schedule":
		return feature.Task != "export"
	case "consumer", "projection", "saga", "flow":
		return true
	default:
		return false
	}
}

func (feature *Feature) readOnly() bool {
	if feature.Work == "list" || feature.Work == "ask" {
		return true
	}
	if feature.ReadOnly != nil {
		return *feature.ReadOnly
	}
	return strings.HasPrefix(feature.Route, "GET ")
}

func (feature *Feature) tenantProblems(params map[string]bool) []string {
	var problems []string
	authKind := feature.Auth.kind()
	if authKind != "bearer" && authKind != "hmac" {
		problems = append(problems, fmt.Sprintf("unsupported auth.kind %q", authKind))
	}
	maxSkew, err := time.ParseDuration(feature.Auth.maxSkew())
	if err != nil || maxSkew <= 0 {
		problems = append(problems, "auth.maxSkew must be a positive duration")
	}
	switch feature.Permission {
	case "", "read", "write":
	default:
		problems = append(problems, fmt.Sprintf("unsupported permission %q", feature.Permission))
	}
	if feature.Tenant == nil {
		if (feature.Kind == "http" || feature.Kind == "saga") && feature.Permission == "" {
			problems = append(problems, "a city route requires permission")
		}
		return problems
	}
	source := feature.Tenant
	switch feature.Kind {
	case "consumer", "projection":
		if source.From != "envelope" && source.From != "payload" {
			problems = append(problems, fmt.Sprintf("field %q does not apply to kind %q with tenant.from %q", "tenant", feature.Kind, source.From))
		}
	case "http", "saga", "flow":
		switch source.From {
		case "token", "partner":
			if source.From == "partner" && authKind != "hmac" {
				problems = append(problems, `tenant.from "partner" requires auth.kind "hmac"`)
			}
			if feature.Permission == "" {
				problems = append(problems, fmt.Sprintf("tenant.from %s requires permission", source.From))
			}
		case "path":
			if !params[source.Param] || !slices.Contains(strings.Split(feature.submitRoute(), "/"), "{"+source.Param+"}") {
				problems = append(problems, fmt.Sprintf("tenant.param %q is not a parameter of the route", source.Param))
			}
			if feature.Permission == "" {
				problems = append(problems, "tenant.from path requires permission")
			}
		case "none":
			if len(feature.Roles) == 0 || slices.ContainsFunc(feature.Roles, func(role string) bool { return strings.TrimSpace(role) == "" }) {
				problems = append(problems, `tenant.from "none" requires a global role in roles`)
			}
			if feature.Permission != "" {
				problems = append(problems, `tenant.from "none" cannot require a city permission`)
			}
		default:
			problems = append(problems, fmt.Sprintf("unsupported tenant.from %q", source.From))
		}
	}
	if source.From != "path" && source.Param != "" {
		problems = append(problems, "tenant.param only applies to tenant.from path")
	}
	return problems
}

// ---- The contracts ------------------------------------------------------------------------------------------------

type declared struct {
	pkg       string
	functions map[string]*ast.FuncDecl
	types     map[string]*ast.TypeSpec
	files     int
	positions *token.FileSet
}

func parse(dir string, sharedTables []string, feature *Feature, registry flagRegistry) (*declared, error) {
	found := &declared{functions: map[string]*ast.FuncDecl{}, types: map[string]*ast.TypeSpec{}}
	entries, err := os.ReadDir(filepath.Clean(dir))
	if err != nil {
		return nil, err
	}
	files := token.NewFileSet()
	found.positions = files
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "zz_generated.go" {
			continue
		}
		filename := filepath.Join(dir, name)
		file, err := parser.ParseFile(files, filename, nil, 0)
		if err != nil {
			return nil, err
		}
		if err := checkContractImports(filename, file.Imports, feature.modulePath); err != nil {
			return nil, err
		}
		if err := checkDirectServiceClient(filepath.Dir(filepath.Dir(dir)), filename, file, feature.modulePath); err != nil {
			return nil, err
		}
		if err := checkRuntimeClock(files, file); err != nil {
			return nil, err
		}
		if err := checkSharedWrites(files, file, feature.modulePath, sharedTables, feature.Shared); err != nil {
			return nil, err
		}
		if feature.Permission == "read" {
			for node := range ast.Preorder(file) {
				if selector, ok := node.(*ast.SelectorExpr); ok && slices.Contains([]string{"Put", "Delete", "DeleteWhere", "Publish"}, selector.Sel.Name) {
					return nil, fmt.Errorf("%s: %s requires write permission", files.Position(selector.Pos()), selector.Sel.Name)
				}
			}
		}
		if err := registry.checkReads(files, file, feature.modulePath, feature.Flags); err != nil {
			return nil, err
		}
		found.files++
		found.pkg = file.Name.Name
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil && decl.Name.IsExported() {
					if previous := found.functions[decl.Name.Name]; previous != nil {
						return nil, fmt.Errorf("%s: duplicate declaration of contract %s (first declared at %s)",
							files.Position(decl.Pos()), decl.Name.Name, files.Position(previous.Pos()))
					}
					found.functions[decl.Name.Name] = decl
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					if spec, ok := spec.(*ast.TypeSpec); ok && spec.Name.Name != "_" {
						if previous := found.types[spec.Name.Name]; previous != nil {
							return nil, fmt.Errorf("%s: duplicate declaration of type %s (first declared at %s)",
								files.Position(spec.Pos()), spec.Name.Name, files.Position(previous.Pos()))
						}
						found.types[spec.Name.Name] = spec
					}
				}
			}
		}
	}
	return found, nil
}

func typesOf(fields *ast.FieldList) []string {
	var list []string
	if fields == nil {
		return list
	}
	for _, field := range fields.List {
		count := max(len(field.Names), 1)
		for range count {
			list = append(list, types.ExprString(field.Type))
		}
	}
	return list
}

// matches reports whether the declared function has the contract's parameter and result types.
func matches(function *ast.FuncDecl, contract contract) bool {
	want := make([]string, 0, len(contract.params))
	for _, each := range contract.params {
		want = append(want, each.typ)
	}
	return function.Type.TypeParams == nil && equal(typesOf(function.Type.Params), want) && equal(typesOf(function.Type.Results), contract.results)
}

func equal(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// bound is one parameter of the request that a field of Input takes.
type bound struct {
	field  string
	path   string
	query  string
	form   string
	number string // "", "int" or "int64"
}

func (feature *Feature) binds(spec *ast.TypeSpec, params map[string]bool) ([]bound, []string) {
	tracked := feature.Tracked != nil
	regional := feature.Tenant != nil && feature.Tenant.From == "none"
	formEnabled := feature.Request != nil && feature.Request.Format == "multipart"
	var list []bound
	var problems []string
	structure, ok := spec.Type.(*ast.StructType)
	if !ok {
		return nil, []string{"Input must be a struct"}
	}
	for _, field := range structure.Fields.List {
		if field.Tag == nil {
			continue
		}
		rawTag, _ := strconv.Unquote(field.Tag.Value)
		tag := reflect.StructTag(rawTag)
		path, query := tag.Get("path"), tag.Get("query")
		form, hasForm := tag.Lookup("form")
		if tracked {
			name := "Input"
			if len(field.Names) > 0 {
				name += "." + field.Names[0].Name
			}
			switch {
			case query != "" || path != "" && !regional:
				problems = append(problems, name+": tracked processes cannot bind path or query fields in this scope")
			case hasForm && (!formEnabled || strings.TrimSpace(form) == ""):
				problems = append(problems, name+": tracked processes cannot use form or json:- fields here. A form tag needs a name and a multipart request")
			case tag.Get("json") == "-" && (!formEnabled || hasForm || path != ""):
				problems = append(problems, name+": tracked processes cannot use form or json:- fields here. Bound values must survive JSON encoding")
			case (hasForm || path != "") && (len(field.Names) != 1 || !field.Names[0].IsExported() || hasForm && path != ""):
				problems = append(problems, name+": use one binding on one exported field")
			case hasForm && form == cmp.Or(feature.Request.FileField, "file"):
				problems = append(problems, name+": form tag conflicts with the upload field")
			}
		}
		if len(field.Names) != 1 || (path == "" && query == "" && form == "") {
			continue
		}
		if form != "" && !formEnabled {
			problems = append(problems, fmt.Sprintf("Input.%s: form tags require a multipart request", field.Names[0].Name))
			continue
		}
		each := bound{field: field.Names[0].Name, path: path, query: query, form: form}
		switch types.ExprString(field.Type) {
		case "string":
		case "int", "int64":
			each.number = types.ExprString(field.Type)
		case "[]string":
			if query == "" || path != "" || form != "" {
				problems = append(problems, fmt.Sprintf("Input.%s: []string is only supported for query parameters", each.field))
				continue
			}
			each.number = "[]string"
		default:
			problems = append(problems, fmt.Sprintf("Input.%s: a path, query or form parameter must be a string, an int or an int64", each.field))
			continue
		}
		if path != "" && !params[path] {
			problems = append(problems, fmt.Sprintf("Input.%s: %q is not a parameter of the route", each.field, path))
			continue
		}
		list = append(list, each)
	}
	return list, problems
}

// ---- Generating --------------------------------------------------------------------------------------------------

func (feature *Feature) checkGuard(root string, shared []string) error {
	guard := feature.Guard
	if guard == nil {
		return nil
	}
	table := guard.name()
	if slices.Contains(shared, table) {
		return fmt.Errorf("guard.row %q must be a city table", table)
	}
	if err := checkTableHandle(root, "guard.row", table); err != nil {
		return err
	}
	if guard.From == "" && (guard.Param == "" || !slices.Contains(strings.Split(feature.Routes.Submit, "/"), "{"+guard.Param+"}")) {
		return fmt.Errorf("guard.param %q must appear in routes.submit", guard.Param)
	}
	if len(guard.Columns) == 0 {
		return errors.New("guard.columns must list at least one column")
	}
	columns, err := tableColumns(root, "guard.row", table)
	if err != nil {
		return err
	}
	for index, name := range guard.Columns {
		if slices.Contains(guard.Columns[:index], name) {
			return fmt.Errorf("guard.columns lists %q twice", name)
		}
		if !slices.ContainsFunc(columns, func(column catalogColumn) bool { return column.Name == name }) {
			return fmt.Errorf("guard.columns names unknown column %q on %q", name, table)
		}
	}
	filename := filepath.Join(root, "store", "tables", "zz_guards.json")
	raw, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		return err
	}
	var catalogue map[string][]string
	if err := json.Unmarshal(raw, &catalogue); err != nil {
		return fmt.Errorf("store/tables/zz_guards.json: %w", err)
	}
	// A new registration replaces the old one, so the message also names the columns that are registered now.
	registered := catalogue[table]
	missing := slices.DeleteFunc(slices.Clone(guard.Columns), func(column string) bool { return slices.Contains(registered, column) })
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("guard.columns: %s of %q missing from the guard catalogue. Register the columns in a migration with SELECT public.guard_columns('public.%s', ARRAY['%s']);",
		strings.Join(missing, ", "), table, table, strings.Join(slices.Concat(registered, missing), "', '"))
}

func generate(featuresDir string, serviceDir string) error {
	modulePath, root, err := consumer(serviceDir)
	if err != nil {
		return err
	}
	catalog, err := readSinkCatalog(root)
	if err != nil {
		return err
	}
	publish := map[string][]string{}
	if _, ok := catalog["audit"]; ok {
		publish["audit"] = []string{"audit"}
	}
	sharedTables, err := readSharedTables(filepath.Join(root, "store"))
	if err != nil {
		return err
	}
	registry, err := generateFlags(filepath.Join(root, "flags"))
	if err != nil {
		return err
	}
	if serviceError := generateServices(root, modulePath); serviceError != nil {
		return serviceError
	}
	if importError := checkHelperImports(root, modulePath, sharedTables, registry); importError != nil {
		return importError
	}
	paths, err := filepath.Glob(filepath.Clean(filepath.Join(featuresDir, "*", "feature.json")))
	if err != nil {
		return err
	}
	sort.Strings(paths)
	var failures []string
	var mounted []mount
	usedFlags := map[string]bool{}
	topics, routes := map[string]string{}, map[string]string{}
	generatedNames := map[string]string{}
	for _, path := range paths {
		feature, err := read(path, sharedTables)
		if err != nil {
			failures = append(failures, err.Error())
			continue
		}
		if feature.writes() && !feature.Audit.specified {
			failures = append(failures, path+": writing feature requires an audit field")
			continue
		}
		if publishError := catalog.addPublish(publish, feature.Publish); publishError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, publishError))
			continue
		}
		feature.publishCatalog = catalog
		if replayError := catalog.checkReplay(feature.Replay); replayError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, replayError))
			continue
		}
		if feature.Replay != nil {
			feature.replayAttempts = catalog[feature.Replay.Sink].Attempts
		}
		generatedName := feature.generatedName()
		if first := generatedNames[generatedName]; first != "" {
			failures = append(failures, fmt.Sprintf("%s: generated name %q also used by %s", path, generatedName, first))
			continue
		}
		generatedNames[generatedName] = path
		dir := filepath.Dir(path)
		for _, problem := range featureRouteProblems(routes, feature) {
			failures = append(failures, fmt.Sprintf("%s: %s", path, problem))
		}
		topic := cmp.Or(feature.Topic, feature.Completion.Topic)
		if other := topics[topic]; topic != "" && other != "" {
			failures = append(failures, fmt.Sprintf("%s: %s already consumes %s", path, other, topic))
		}
		topics[topic] = feature.name
		if classificationError := checkFieldClassification(root, []featureCheckTarget{{dir: dir, feature: feature}}); classificationError != nil {
			failures = append(failures, classificationError.Error())
			continue
		}
		if rowError := feature.checkRowResource(root); rowError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, rowError))
			continue
		}
		if listError := feature.List.checkSchema(root); listError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, listError))
			continue
		}
		if sweepError := feature.checkSweepSource(root); sweepError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, sweepError))
			continue
		}
		if guardError := feature.checkGuard(root, sharedTables); guardError != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", path, guardError))
			continue
		}
		for _, flag := range feature.Flags {
			if _, ok := registry[flag]; !ok {
				failures = append(failures, fmt.Sprintf("%s: unknown flag %q", path, flag))
			}
			usedFlags[flag] = true
		}
		feature.modulePath = modulePath
		pkg, err := build(dir, feature, sharedTables, registry)
		if err != nil {
			failures = append(failures, err.Error())
			continue
		}
		mounted = append(mounted, mount{dir: dir, pkg: pkg})
	}
	for _, key := range slices.Sorted(maps.Keys(registry)) {
		if !usedFlags[key] {
			failures = append(failures, fmt.Sprintf("flags.json: flag %q is not listed by any feature", key))
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("%w:\n%s", errorsInFiles, strings.Join(failures, "\n"))
	}
	return writeService(serviceDir, modulePath, root, mounted, publish, catalog)
}

func routeOwner(routes map[string]string, route string, owner string) string {
	if route == "" {
		return ""
	}
	key := routeKey(route)
	previous := routes[key]
	if previous == "" {
		routes[key] = owner
	}
	return previous
}

func routeKey(route string) string {
	method, path, _ := strings.Cut(route, " ")
	return method + " " + paramPattern.ReplaceAllString(path, "{}")
}

func checkRouteCollisions(features []*Feature) []string {
	routes := map[string]string{}
	problems := make([]string, 0, len(features))
	for _, feature := range features {
		problems = append(problems, featureRouteProblems(routes, feature)...)
	}
	return problems
}

func featureRouteProblems(routes map[string]string, feature *Feature) []string {
	var problems []string
	for _, route := range []string{feature.submitRoute(), feature.Routes.Status, feature.Routes.Callback, feature.Routes.Apply, feature.Routes.Discard} {
		if owner := routeOwner(routes, route, feature.name); owner != "" {
			problems = append(problems, fmt.Sprintf("%s already answers %s", owner, route))
		}
	}
	if feature.Ingress.Kind == "push" {
		for _, route := range []string{feature.Ingress.Route, "OPTIONS " + strings.TrimPrefix(feature.Ingress.Route, "POST ")} {
			if owner := routeOwner(routes, route, feature.name); owner != "" {
				problems = append(problems, fmt.Sprintf("%s already answers %s", owner, route))
			}
		}
	}
	if feature.Tracked != nil {
		if owner := routeOwner(routes, feature.Tracked.Route, feature.name); owner != "" {
			problems = append(problems, fmt.Sprintf("tracked status route %s conflicts with %s", feature.Tracked.Route, owner))
		}
	}
	return problems
}

type mount struct {
	dir string
	pkg string
}

// build checks one feature's contracts and writes its zz_generated.go. Without contracts, it writes the stub.
func build(dir string, feature *Feature, sharedTables []string, registry flagRegistry) (string, error) {
	found, err := parse(dir, sharedTables, feature, registry)
	if err != nil {
		return "", err
	}
	feature.prepare = found.functions["Prepare"] != nil
	if begin := found.functions["Begin"]; feature.Kind == "saga" && begin != nil {
		feature.beginRead = len(typesOf(begin.Type.Params)) == 3
	}
	if process := found.functions["Process"]; feature.Tracked != nil && process != nil {
		feature.processResult = slices.Equal(typesOf(process.Type.Results), []string{"Result", "error"})
	}
	kinds, contracts := feature.contracts()
	if found.files == 0 {
		found.pkg = feature.generatedName()
		if writeError := write(filepath.Join(dir, "contracts.go"), stub(found.pkg, feature, kinds, contracts)); writeError != nil {
			return "", writeError
		}
		if found, err = parse(dir, sharedTables, feature, registry); err != nil {
			return "", err
		}
	}
	var problems []string
	for _, each := range kinds {
		if found.types[each.name] == nil {
			problems = append(problems, fmt.Sprintf("type %s is missing. %s", each.name, each.doc))
		}
	}
	if problem := feature.checkSweepItem(found.types["Item"]); problem != "" {
		problems = append(problems, problem)
	}
	if callback := found.types["Callback"]; feature.CallbackFile != nil && callback != nil &&
		(!callback.Assign.IsValid() || callback.TypeParams != nil || types.ExprString(callback.Type) != "factory.StoredFile") {
		problems = append(problems, "callbackFile requires type Callback = factory.StoredFile")
	}
	if file := feature.File; file != nil {
		file.field = eventStringField(found.types["Event"], file.Name)
		if file.field == "" {
			problems = append(problems, fmt.Sprintf("file.name %q must name a string JSON field of Event", file.Name))
		}
	}
	present := map[string]bool{}
	known := make(map[string]bool, len(contracts))
	for _, each := range contracts {
		known[each.name] = true
		if found.types[each.name] != nil {
			problems = append(problems, fmt.Sprintf("type %s has the name of the contract %s. Give the type another name.", each.name, each.name))
			continue
		}
		function := found.functions[each.name]
		switch {
		case function == nil && each.required:
			problems = append(problems, fmt.Sprintf("%s is missing. %s\n      Declare it as: %s", each.name, each.doc, each.signature()))
		case function == nil:
		case !matches(function, each):
			problems = append(problems, fmt.Sprintf("%s has the wrong signature.\n      Declare it as: %s", each.name, each.signature()))
		default:
			present[each.name] = true
			feature.usesServices = feature.usesServices || slices.Contains(each.params, servicesParam)
			if each.name == "Filter" && feature.Cache != nil && filterUsesCaller(function) {
				problems = append(problems, fmt.Sprintf("%s: cache cannot be used when Filter uses its caller parameter",
					found.positions.Position(function.Pos())))
			}
			if each.name == "Steps" && feature.Cache != nil && envUsesCaller(function, stepsEnvParameter) {
				problems = append(problems, fmt.Sprintf("%s: cache cannot be used when Steps reads env.Caller or passes env on",
					found.positions.Position(function.Pos())))
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(found.functions)) {
		if !known[name] {
			problems = append(problems, fmt.Sprintf("%s: unknown contract %s; only vocabulary functions may be exported",
				found.positions.Position(found.functions[name].Pos()), name))
		}
	}
	var bounds []bound
	if input := found.types["Input"]; input != nil {
		params := map[string]bool{}
		for _, each := range paramPattern.FindAllStringSubmatch(feature.submitRoute(), -1) {
			params[each[1]] = true
		}
		var more []string
		bounds, more = feature.binds(input, params)
		problems = append(problems, more...)
	}
	if len(problems) > 0 {
		return "", fmt.Errorf("%s (feature %s):\n  - %s", dir, feature.name, strings.Join(problems, "\n  - "))
	}
	return found.pkg, write(filepath.Join(dir, "zz_generated.go"), wiring(found.pkg, feature, present, bounds))
}

func write(path string, source string) error {
	formatted, err := format.Source([]byte(source))
	if err != nil {
		return fmt.Errorf("%s: the build wrote code that does not parse (a bug in the build): %w\n%s", path, err, source)
	}
	return os.WriteFile(filepath.Clean(path), formatted, 0o600)
}

const header = "// Code generated by cmd/mtc from feature.json. DO NOT EDIT.\n\n"

// imports returns the import block that the code uses.
func (feature *Feature) imports(code string) string {
	all := []struct{ name, path string }{
		{"context", "context"}, {"errors", "errors"}, {"fmt", "fmt"}, {"http", "net/http"}, {"time", "time"},
		{"app", feature.modulePath + "/app"},
		{"factory", coreModule + "/factory"},
		{"platform", coreModule + "/platform"},
		{"flags", feature.modulePath + "/flags"},
		{"store", coreModule + "/store"},
		{"tables", feature.modulePath + "/store/tables"},
	}
	text := []byte("import (\n")
	local := false
	for _, each := range all {
		if !regexp.MustCompile(`\b` + each.name + `\.`).MatchString(code) {
			continue
		}
		if strings.Contains(each.path, ".") && !local {
			local = true
			text = append(text, '\n')
		}
		text = fmt.Appendf(text, "\t%q\n", each.path)
	}
	return string(append(text, ")\n\n"...))
}

func duration(text string) string {
	if text == "" {
		return "0"
	}
	// Feature validation already checked each duration.
	value, _ := time.ParseDuration(text)
	switch {
	case value%time.Second == 0:
		return fmt.Sprintf("%d * time.Second", value/time.Second)
	case value%time.Millisecond == 0:
		return fmt.Sprintf("%d * time.Millisecond", value/time.Millisecond)
	}
	return fmt.Sprintf("time.Duration(%d)", value)
}

func policies(calls map[string]Policy) string {
	if len(calls) == 0 {
		return ""
	}
	names := make([]string, 0, len(calls))
	for name := range calls {
		names = append(names, name)
	}
	sort.Strings(names)
	text := []byte("map[string]factory.Policy{\n")
	for _, name := range names {
		policy := calls[name]
		text = fmt.Appendf(text, "%q: {Attempts: %d, Base: %s, Max: %s, Timeout: %s, Failures: %d, Cooldown: %s},\n", name,
			policy.Attempts, duration(policy.Base), duration(policy.Max), duration(policy.Timeout), policy.Failures, duration(policy.Cooldown))
	}
	return string(append(text, '}'))
}

func stringList(list []string, element string) string {
	if list == nil {
		return "nil"
	}
	quoted := make([]string, len(list))
	for index, each := range list {
		quoted[index] = fmt.Sprintf("%q", each)
	}
	return "[]" + element + "{" + strings.Join(quoted, ", ") + "}"
}

func bind(bounds []bound) string {
	if len(bounds) == 0 {
		return ""
	}
	text := []byte("Bind: func(input *Input, request *http.Request) error {\n")
	for _, each := range bounds {
		if each.number == "[]string" {
			text = fmt.Appendf(text, "if len(request.URL.RawQuery) > 1<<20 { return factory.Status{Code: http.StatusRequestURITooLong, Message: \"the query exceeds its size limit\"} }\ninput.%s = request.URL.Query()[%q]\n", each.field, each.query)
			continue
		}
		if each.number == "" {
			if each.form != "" {
				text = fmt.Appendf(text, "input.%s = factory.FormText(request, %q)\n", each.field, each.form)
			} else {
				text = fmt.Appendf(text, "input.%s = factory.Text(request, %q, %q)\n", each.field, each.path, each.query)
			}
			continue
		}
		if each.form != "" {
			text = fmt.Appendf(text, "if number, err := factory.FormNumber(request, %q); err != nil {\nreturn err\n} else {\ninput.%s = %s(number)\n}\n", each.form, each.field, each.number)
			continue
		}
		text = fmt.Appendf(text, "if number, err := factory.Number(request, %q, %q); err != nil {\nreturn err\n} else {\ninput.%s = %s(number)\n}\n",
			each.path, each.query, each.field, each.number)
	}
	return string(append(text, "return nil\n},\n"...))
}

func common(feature *Feature) string {
	text := fmt.Sprintf("Name: %q,\nRoute: %q,\nRoles: %s,\n", feature.name, feature.submitRoute(), stringList(feature.Roles, "string"))
	if feature.Environments != nil {
		text += "Environments: " + stringList(feature.Environments, "platform.Environment") + ",\n"
	}
	if feature.Status != 0 {
		text += fmt.Sprintf("Status: %d,\n", feature.Status)
	}
	if allowance := feature.Allowance; allowance != nil {
		text += fmt.Sprintf("Allowance: &factory.Allowance{Rate: %v, Burst: %v},\n", allowance.Rate, allowance.Burst)
	}
	if tenant := feature.Tenant; tenant != nil {
		text += fmt.Sprintf("Tenant: factory.TenantSource{From: %q, Param: %q},\n", tenant.From, tenant.Param)
	}
	if feature.Permission != "" {
		text += fmt.Sprintf("Permission: %q,\n", feature.Permission)
	}
	if feature.Auth.kind() == "hmac" {
		text += fmt.Sprintf("PartnerMaxSkew: %s,\n", duration(feature.Auth.maxSkew()))
	}
	if request := feature.Request; request != nil {
		bucket := ""
		if request.Bucket != "" {
			bucket = fmt.Sprintf(", Bucket: %q", request.Bucket)
		}
		text += fmt.Sprintf("Request: factory.Request{Format: %q, FileField: %q, MaxBytes: %d, Accept: %s%s},\n",
			request.Format, request.FileField, request.MaxBytes, stringList(request.Accept, "string"), bucket)
	}
	if response := feature.Response; response != nil {
		text += fmt.Sprintf("Response: factory.Response{Format: %q, MaxBytes: %d},\n", response.Format, response.MaxBytes)
	}
	return text
}

// wiring is the feature's zz_generated.go: the settings of feature.json and the contracts, handed to the runtime.
func wiring(pkg string, feature *Feature, present map[string]bool, bounds []bound) string {
	var body, settings string
	setup := feature.publishWiring()
	if len(feature.Flags) != 0 {
		setup += "runtime.FlagDefault = flags.Default\n"
	}
	transient := "nil"
	if present["Transient"] {
		transient = "Transient"
	}
	calls := policies(feature.Calls)
	policyField := ""
	if calls != "" || feature.Kind == "saga" {
		setup += "policies := " + cmp.Or(calls, "map[string]factory.Policy{}") + "\n"
		setup += "services = services.WithPolicies(policies)\n"
		policyField = "Policies: policies,\n"
	}
	if feature.usesServices {
		setup += "services.Clock, services.Logger = runtime.Deps.Clock, runtime.Deps.Logger\n"
		if feature.Kind != "saga" {
			setup += "services = services.WithTransient(" + transient + ")\n"
		}
	}
	mount := func(body string) string {
		code := "// Mount adds the feature to a service.\nfunc Mount(runtime *factory.Runtime, service *factory.Service, services app.Services) error {\n" +
			setup + body + "}\n\n" +
			"// NewService is the feature alone, as its tests build it.\nfunc NewService(deps platform.Dependencies) (factory.Service, error) {\nreturn app.Build(deps, Mount)\n}\n"
		return header + "package " + pkg + "\n\n" + feature.imports(code) + code
	}
	if feature.Kind == "schedule" {
		return mount(feature.scheduleWiring(present))
	}
	if len(feature.Shared) != 0 {
		settings = "Shared: " + stringList(feature.Shared, "string") + ",\n"
	}
	if feature.RegionSwitch {
		settings += "RegionSwitch: true,\n"
	}
	if feature.SkipMissingQueue {
		settings += "SkipMissingQueue: true,\n"
	}
	if feature.Concurrency != nil {
		settings += fmt.Sprintf("Concurrency: %d,\n", *feature.Concurrency)
	}
	optional := func(name string) string {
		if present[name] {
			return fmt.Sprintf("%s: %s,\n", name, name)
		}
		return ""
	}
	if feature.Ingress.Kind == "push" {
		settings += fmt.Sprintf("Push: factory.PushIngress{Route: %q, Protocol: %q},\n", feature.Ingress.Route, feature.Ingress.Protocol)
	}
	settings += feature.auditWiring(present)
	if len(feature.Flags) != 0 {
		settings += "Flags: " + stringList(feature.Flags, "string") + ",\n"
	}
	switch feature.Kind {
	case "flow":
		settings += optional("OnTerminal") + optional("GuardKey") + optional("CallbackRunID") + optional("CheckAccess") + optional("Revalidate") + optional("OnPollDone")
		if feature.DenyDelegated {
			settings += "DenyDelegated: true,\n"
		}
		if feature.RequireMFA {
			settings += "RequireMFA: true,\n"
		}
		if feature.MaxAuthAge != "" {
			settings += "MaxAuthAge: " + duration(feature.MaxAuthAge) + ",\n"
		}
		if feature.DenyAgents {
			settings += "DenyAgents: true,\n"
		}
		if feature.AccessAudit {
			settings += "AccessAudit: true,\n"
		}
		if feature.AccessAuditMandatory {
			settings += "AccessAuditMandatory: true,\n"
		}
		if feature.Guard != nil {
			settings += fmt.Sprintf("GuardRow: %q, GuardParam: %q,\n", feature.Guard.name(), feature.Guard.Param)
		}
		if feature.Review != nil {
			if feature.Review.DistinctApprover {
				settings += "ReviewDistinctApprover: true,\n"
			}
			if feature.Review.DenyAgents {
				settings += "ReviewDenyAgents: true,\n"
			}
			settings += fmt.Sprintf("ReviewMaxAge: %s, ApplyRoute: %q, DiscardRoute: %q,\nApply: Apply,\n%s",
				duration(feature.Review.MaxAge), feature.Routes.Apply, feature.Routes.Discard, optional("Discard"))
		}
		var dispatch, dispatchCall string
		if feature.hasDispatch() {
			dispatch = fmt.Sprintf("Attempts: %d,\nTimeout: %s,\nWorkers: %d,\n", feature.Dispatch.Attempts, duration(feature.Dispatch.Timeout), feature.Dispatch.Workers)
			dispatchCall = "Dispatch: func(ctx context.Context, key string, state *State) error { return Dispatch(ctx, services, key, state) },\n"
		}
		completion := dispatchCall + "Poll: func(ctx context.Context, state State) (factory.PollOutcome[Result], error) { return Poll(ctx, services, state) },\n"
		if auth := feature.CallbackAuth; auth != nil {
			completion = dispatchCall + fmt.Sprintf("CallbackRoute: %q,\nCallbackAuth: factory.FlowCallbackAuth{Partner: %q, MaxSkew: %s},\n",
				feature.Routes.Callback, auth.Partner, duration(auth.MaxSkew))
			if file := feature.CallbackFile; file != nil {
				completion += fmt.Sprintf("CallbackFile: &factory.FlowCallbackFile{Bucket: %q, MaxBytes: %d, Types: %s},\nCompleteFile: Complete,\n",
					file.Bucket, file.MaxBytes, stringList(file.Types, "string"))
			} else {
				completion += "Complete: factory.DecodeFlowCallback(Complete),\n"
			}
		}
		if feature.Completion.Mode == "event" {
			dispatch = fmt.Sprintf("Attempts: %d,\n", feature.Attempts)
			completion = fmt.Sprintf("Topic: %q,\nEvent: factory.DecodeFlowEvent(Correlate, Complete),\n", feature.Completion.Topic)
		}
		body = fmt.Sprintf("return factory.ServeFlow(runtime, service, factory.FlowEndpoint[Input, State, Result]{\n%s%sStatusRoute: %q,\nMode: %q,\nMaxAge: %s,\nRetain: %s,\nStateVersion: %d,\n%s%sValidate: Validate,\nAuthorize: Authorize,\nSame: Same,\nBegin: Begin,\n%s%s})\n",
			common(feature)+settings, policyField, feature.Routes.Status, feature.Completion.Mode,
			duration(feature.MaxAge), duration(feature.Retain), feature.StateVersion, dispatch, bind(bounds), completion, optional("Transient"))
	case "consumer":
		handler := "Handle: Handle,\n"
		if present["Prepare"] {
			handler = "Prepare: factory.PrepareWork(services, Prepare, Handle),\n"
		}
		if feature.File != nil {
			settings += feature.fileWiring()
			handler = "HandleFile: Handle,\n"
		}
		body = fmt.Sprintf("return factory.Subscribe(runtime, service, factory.Subscriber[Event]{\nName: %q,\nTopic: %q,\nAttempts: %d,\n%s%s%s%s%s%s})\n",
			feature.name, feature.Topic, max(feature.Attempts, 1), settings, optional("Tenant"), optional("Identify"), optional("Stamp"), handler, optional("Poison"))
	case "projection":
		body = fmt.Sprintf("return factory.Follow(runtime, service, factory.Projection[Event, View]{\nName: %q,\nTopic: %q,\nView: %q,\nAttempts: %d,\n%s%sOrder: Order,\nProject: Project,\n%s})\n",
			feature.name, feature.Topic, feature.View, max(feature.Attempts, 1), settings, optional("Tenant"), optional("Poison"))
	case "saga":
		begin := "Begin"
		if feature.beginRead {
			begin = "BeginRead"
		}
		var steps []byte
		for _, step := range feature.Steps {
			undo := "nil"
			if step.Undo {
				undo = "Undo" + pascal(step.Name)
			}
			dependency := step.Calls
			if dependency == "" {
				dependency = feature.name + "/" + step.Name // a step that calls no service gets its own breaker
			}
			steps = fmt.Appendf(steps, "factory.SagaStep(services, %q, %s, %q, policies, %s, %s, %s),\n", step.Name, stringList(step.After, "string"), dependency, transient, "Step"+pascal(step.Name), undo)
		}
		body = fmt.Sprintf("return factory.ServeSaga(runtime, service, factory.SagaEndpoint[Input, State, Output]{\n%sDeadline: %s,\n%sValidate: Validate,\nAuthorize: Authorize,\nSame: Same,\n%s: Begin,\nSteps: []factory.Step[State]{\n%s},\nFinish: Finish,\n})\n",
			common(feature)+settings, duration(feature.Deadline), bind(bounds), begin, steps)
	default:
		resource, output := "struct{}", "Output"
		if feature.Resource != nil {
			resource = "Resource"
		}
		if feature.processResult {
			output = "Result"
		} else if feature.Work == "process" && !present["Audit"] {
			output = "struct{}"
		}
		text := common(feature) + settings
		if source := feature.Resource; source != nil {
			switch {
			case source.Row != "":
				handle, _ := tableNames(source.Row)
				text += fmt.Sprintf("Resource: &factory.Source{Param: %q, Row: %q},\nRow: factory.RowResource(tables.%s, func(row Resource) (string, int64) { return row.ID, row.Version }),\n", source.Param, source.Row, handle)
			case source.Table != "":
				text += fmt.Sprintf("Resource: &factory.Source{Table: %q, Param: %q},\n", source.Table, source.Param)
			default:
				text += fmt.Sprintf("Resource: &factory.Source{View: %q, Param: %q},\n", source.View, source.Param)
			}
		}
		if feature.Idempotent {
			text += "Idempotent: true,\nSame: Same,\n"
		}
		if capacity := feature.Capacity; capacity != nil {
			text += fmt.Sprintf("Capacity: &factory.Capacity{Waiting: %d, Workers: %d},\n", capacity.Waiting, capacity.Workers)
		}
		if feature.Fanout == "tenants" {
			text += "FanoutTenants: true,\n"
		}
		if tracked := feature.Tracked; tracked != nil {
			text += fmt.Sprintf("Tracked: &factory.TrackedSettings{Route: %q, Attempts: %d, Timeout: %s, Retain: %s},\n",
				tracked.Route, tracked.Attempts, duration(tracked.Timeout), duration(tracked.Retain))
		}
		if replay := feature.Replay; replay != nil {
			text += fmt.Sprintf("Replay: &factory.ReplaySettings{Sink: %q, MaxItems: %d, Attempts: %d", replay.Sink, replay.MaxItems, feature.replayAttempts)
			if replay.MaxAge != nil {
				text += ", MaxAge: " + duration(*replay.MaxAge)
			}
			text += "},\n"
		}
		if feature.readOnly() {
			text += "ReadOnly: true,\n"
		}
		if cache := feature.Cache; cache != nil {
			text += fmt.Sprintf("Cache: &factory.CacheSettings{TTL: %s, Entries: %d},\n", duration(cache.TTL), cache.Entries)
		}
		if feature.Scan > 0 {
			text += fmt.Sprintf("Scan: %d,\n", feature.Scan)
		}
		if feature.Isolation == "serializable" {
			retries := 3
			if feature.Retries != nil {
				retries = *feature.Retries
			}
			text += fmt.Sprintf("Isolation: platform.Serializable,\nRetries: %d,\n", retries)
		}
		if feature.DenyDelegated {
			text += "DenyDelegated: true,\n"
		}
		if feature.RequireMFA {
			text += "RequireMFA: true,\n"
		}
		if feature.MaxAuthAge != "" {
			text += "MaxAuthAge: " + duration(feature.MaxAuthAge) + ",\n"
		}
		if feature.DenyAgents {
			text += "DenyAgents: true,\n"
		}
		if feature.AccessAudit {
			text += "AccessAudit: true,\n"
		}
		if feature.AccessAuditMandatory {
			text += "AccessAuditMandatory: true,\n"
		}
		text += optional("CheckAccess")
		text += policyField + bind(bounds) + "Validate: Validate,\n" + optional("Restrict") + optional("Parse") + optional("Format")
		if feature.Work == "ask" {
			if feature.DenyAgents {
				settings += "DenyAgents: true,\n"
			}
			if feature.DenyDelegated {
				settings += "DenyDelegated: true,\n"
			}
			if feature.RequireMFA {
				settings += "RequireMFA: true,\n"
			}
			if feature.MaxAuthAge != "" {
				settings += "MaxAuthAge: " + duration(feature.MaxAuthAge) + ",\n"
			}
			body = fmt.Sprintf("return factory.Ask(runtime, service, factory.AskEndpoint[Input, Output]{\n%sValidate: Validate,\n%sAuthorize: func(caller platform.Identity, input Input) error { return Authorize(caller, input) },\nAsk: func(ctx context.Context, input Input) (Output, error) { return Ask(ctx, services, input) },\n})\n", common(feature)+settings+bind(bounds), optional("Restrict"))
			return mount(body)
		}
		if feature.Resource != nil {
			text += "Authorize: Authorize,\n"
		} else {
			text += "Authorize: func(caller platform.Identity, _ struct{}, input Input) error { return Authorize(caller, input) },\n"
		}
		text += optional("Transient")
		if len(feature.fileBuckets) != 0 {
			text += "Files: " + stringList(feature.fileBuckets, "string") + ",\nReadFiles: ReadFiles,\n"
		}
		if present["Optional"] && feature.Resource == nil {
			text += "Optional: func(ctx context.Context, _ struct{}, input Input, output *Output) error { return Optional(ctx, services, input, output) },\n"
		} else if present["Optional"] {
			text += "Optional: func(ctx context.Context, resource Resource, input Input, output *Output) error { return Optional(ctx, services, resource, input, output) },\n"
		}
		switch feature.Work {
		case "list":
			body = listWiring(text, feature.List)
		case "apply":
			text += "Apply: Apply,\n"
		case "claim":
			text += "Claim: Claim,\n"
		case "process":
			switch {
			case feature.processResult && present["Prepare"]:
				text += "PrepareResult: factory.PrepareResult(services, Prepare, Process),\n"
			case feature.processResult:
				text += "ProcessResult: Process,\n"
			case present["Prepare"]:
				text += "Prepare: factory.PrepareWork(services, Prepare, Process),\n"
			default:
				text += "Process: Process,\n"
			}
		default:
			if feature.Resource != nil {
				text += "Steps: Steps,\n"
			} else {
				text += "Steps: func(ctx context.Context, env factory.Env, _ struct{}, input Input) (Output, error) { return Steps(ctx, env, input) },\n"
			}
		}
		if feature.Work != "list" {
			body = fmt.Sprintf("return factory.Serve(runtime, service, factory.Endpoint[Input, %s, %s]{\n%s})\n", resource, output, text)
		}
	}
	return mount(body)
}

// stub is the contracts.go of a new feature: every type and contract, with its decision, to fill in.
func stub(pkg string, feature *Feature, kinds []kind, contracts []contract) string {
	var code []byte
	for _, each := range kinds {
		if each.name == "Resource" && feature.Resource.Row != "" {
			_, model := tableNames(feature.Resource.Row)
			code = fmt.Appendf(code, "// %s\ntype Resource = tables.%s\n\n", each.doc, model)
			continue
		}
		if each.name == "Row" {
			_, model := tableNames(feature.List.Row)
			code = fmt.Appendf(code, "// %s\ntype Row = tables.%s\n\n", each.doc, model)
			continue
		}
		if each.name == "Item" {
			_, model := tableNames(feature.Source.name())
			code = fmt.Appendf(code, "// %s\ntype Item = tables.%s\n\n", each.doc, model)
			continue
		}
		if each.name == "Callback" && feature.CallbackFile != nil {
			code = fmt.Appendf(code, "// %s\ntype Callback = factory.StoredFile\n\n", each.doc)
			continue
		}
		code = fmt.Appendf(code, "// %s\ntype %s struct{}\n\n", each.doc, each.name)
	}
	for _, each := range contracts {
		if !each.required {
			continue
		}
		code = fmt.Appendf(code, "// %s\n%s {\n%s\n}\n\n", each.doc, each.signature(), each.stub)
	}
	intro := fmt.Sprintf("// Package %s holds the decisions of the feature %s. The build calls them (see REFERENCE.md).\n// Fill in every function, and keep the signatures.\n", pkg, feature.name)
	source := string(code)
	return intro + "package " + pkg + "\n\n" + feature.imports(source) + source
}

func (feature *Feature) generatedName() string {
	return strings.ReplaceAll(feature.name, "-", "")
}

func pascal(name string) string {
	var text strings.Builder
	upper := true
	for _, each := range name {
		if each == '-' {
			upper = true
			continue
		}
		if upper {
			each = unicode.ToUpper(each)
			upper = false
		}
		text.WriteRune(each)
	}
	return text.String()
}

// ---- The service ------------------------------------------------------------------------------------------------

// A consumer can live at the module root or in a subdirectory alongside other consumers.
func consumer(child string) (string, string, error) {
	root, err := filepath.Abs(filepath.Dir(filepath.Clean(child)))
	if err != nil {
		return "", "", err
	}
	modulePath, dir, err := module(root)
	if err != nil {
		return "", "", err
	}
	relative, err := filepath.Rel(dir, root)
	if err != nil {
		return "", "", err
	}
	return path.Join(modulePath, filepath.ToSlash(relative)), root, nil
}

func module(start string) (string, string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", "", err
	}
	for {
		file := filepath.Join(dir, "go.mod")
		raw, readError := os.ReadFile(filepath.Clean(file))
		if readError == nil {
			name := modfile.ModulePath(raw)
			if name == "" {
				return "", "", fmt.Errorf("%s: missing module path", file)
			}
			return name, dir, nil
		}
		if !errors.Is(readError, os.ErrNotExist) {
			return "", "", readError
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", "", errors.New("no go.mod above " + start)
		}
		dir = parent
	}
}

func writeService(serviceDir string, modulePath string, root string, mounted []mount, publish map[string][]string, catalog sinkCatalog) error {
	if err := os.MkdirAll(filepath.Clean(serviceDir), 0o750); err != nil {
		return err
	}
	imported := fmt.Appendf(nil, "import (\n\t%q\n\t%q\n\t%q\n", coreModule+"/factory", coreModule+"/platform", modulePath+"/app")
	var list []byte
	used := map[string]int{"app": 1, "factory": 1, "platform": 1}
	for _, each := range mounted {
		absolute, err := filepath.Abs(each.dir)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, absolute)
		if err != nil {
			return err
		}
		alias := each.pkg
		if used[alias] > 0 {
			alias = fmt.Sprintf("%s%d", alias, used[each.pkg])
		}
		used[each.pkg]++
		imported = fmt.Appendf(imported, "\t%s %q\n", alias, modulePath+"/"+filepath.ToSlash(relative))
		list = fmt.Appendf(list, "\t\t%s.Mount,\n", alias)
	}
	if len(publish) != 0 || len(catalog) != 0 {
		list = append(list, "\t\tfunc(_ *factory.Runtime, service *factory.Service, _ app.Services) error {\n"...)
		for _, event := range slices.Sorted(maps.Keys(publish)) {
			list = fmt.Appendf(list, "\t\t\tservice.OutboxRoutes[%q] = %s\n", event, stringList(publish[event], "string"))
		}
		for _, sink := range slices.Sorted(maps.Keys(catalog)) {
			list = fmt.Appendf(list, "\t\t\tservice.OutboxAttempts[%q] = %d\n", sink, catalog[sink].Attempts)
			list = fmt.Appendf(list, "\t\t\tservice.%s[%q] = %d\n", outboxWorkersField, sink, catalog[sink].Workers)
		}
		list = append(list, "\t\t\treturn nil\n\t\t},\n"...)
	}
	code := header + "// Package service mounts every feature on one runtime.\npackage service\n\n" + string(imported) + ")\n\n" +
		"// NewService returns the service with every feature.\nfunc NewService(deps platform.Dependencies) (factory.Service, error) {\n\tservices, err := app.ConfiguredServices(deps)\nif err != nil { return factory.Service{}, err }\nreturn NewServiceWithServices(deps, services)\n}\n\n// NewServiceWithServices mounts all features with the host’s configured handles.\nfunc NewServiceWithServices(deps platform.Dependencies, services app.Services) (factory.Service, error) {\n\treturn factory.BuildWithServices(deps, services,\n" + string(list) + "\t)\n}\n"
	return write(filepath.Join(serviceDir, "zz_generated.go"), code+catalog.policyWiring())
}
