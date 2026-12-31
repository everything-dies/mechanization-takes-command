package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/constant"
	"go/types"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/internal/journey"
	"github.com/everything-dies/mechanization-takes-command/internal/migrations"
	pgquery "github.com/pganalyze/pg_query_go/v6"
	"golang.org/x/tools/go/packages"
)

type anatomyManifest struct {
	Kind       string              `json:"kind"`
	Route      string              `json:"route"`
	Roles      []string            `json:"roles"`
	Status     int                 `json:"status"`
	Resource   *Resource           `json:"resource"`
	ReadOnly   *bool               `json:"readonly"`
	Work       string              `json:"work"`
	List       *List               `json:"list"`
	Cache      json.RawMessage     `json:"cache"`
	Isolation  string              `json:"isolation"`
	Retries    *int                `json:"retries"`
	Idempotent bool                `json:"idempotent"`
	Auth       *AuthSettings       `json:"auth"`
	RequireMFA bool                `json:"requireMFA"`
	MaxAuthAge string              `json:"maxAuthAge"`
	Allowance  *Allowance          `json:"allowance"`
	Fanout     string              `json:"fanout"`
	Tracked    *Tracked            `json:"tracked"`
	Replay     *Replay             `json:"replay"`
	Calls      map[string]Policy   `json:"calls"`
	Steps      []SagaStep          `json:"steps"`
	Topic      string              `json:"topic"`
	Ingress    Ingress             `json:"ingress"`
	View       string              `json:"view"`
	Tenant     *TenantSource       `json:"tenant"`
	Shared     []string            `json:"shared"`
	Permission string              `json:"permission"`
	RegionSw   bool                `json:"regionSwitch"`
	Request    *RequestSettings    `json:"request"`
	Response   *ResponseSettings   `json:"response"`
	Scope      string              `json:"scope"`
	Source     *SweepSource        `json:"source"`
	Publish    map[string][]string `json:"publish"`
	Audit      AuditDeclaration    `json:"audit"`
	Routes     FlowRoutes          `json:"routes"`
	Completion FlowCompletion      `json:"completion"`
	MaxAge     string              `json:"maxAge"`
	Guard      *Guard              `json:"guard"`
	Review     *FlowReview         `json:"review"`
}

type tableOpMask uint8

const (
	opRead tableOpMask = 1 << iota
	opWriteInsert
	opWriteUpsert
	opWriteCAS
	opLock
	opReplace
	opDelete
	opGuard
)

func (m tableOpMask) list() []string {
	out := make([]string, 0, 4)
	if m&opRead != 0 {
		out = append(out, "read")
	}
	if m&opWriteInsert != 0 {
		out = append(out, "write_insert")
	}
	if m&opWriteUpsert != 0 {
		out = append(out, "write_upsert")
	}
	if m&opWriteCAS != 0 {
		out = append(out, "write_cas")
	}
	if m&opLock != 0 {
		out = append(out, "lock")
	}
	if m&opReplace != 0 {
		out = append(out, "replace")
	}
	if m&opDelete != 0 {
		out = append(out, "delete")
	}
	if m&opGuard != 0 {
		out = append(out, "guard")
	}
	return out
}

func (m tableOpMask) isMutating() bool {
	return m&(opWriteInsert|opWriteUpsert|opWriteCAS|opLock|opReplace|opDelete|opGuard) != 0
}

type funcSummary struct {
	pkgPath   string
	name      string
	directOps map[string]tableOpMask
	lockOrder []string
	callees   []*types.Func
}

// buildAnatomy compiles SQL migrations, Go contract AST + lib/ call graph,
// feature manifests, outbox sinks, external services, and OpenAPI 3.1 schemas
// into a single deterministic AnatomyModel.
func buildAnatomy(root, featuresDir string) (AnatomyModel, error) {
	modulePath, _, modErr := module(root)
	if modErr != nil {
		modulePath = filepath.Base(root)
	}
	auditReport, _, err := buildAuditReport(root, featuresDir)
	if err != nil {
		return AnatomyModel{}, err
	}

	const loadMode = packages.NeedName | packages.NeedFiles | packages.NeedSyntax |
		packages.NeedTypes | packages.NeedTypesInfo | packages.NeedImports | packages.NeedDeps
	pkgByDir, allPkgs := loadWorkspacePackages(root, featuresDir, loadMode, true)

	openapiDoc, err := generateOpenAPIWithPackages(root, featuresDir, pkgByDir)
	if err != nil {
		return AnatomyModel{}, err
	}
	sinksCatalog, err := readSinkCatalog(root)
	if err != nil {
		return AnatomyModel{}, err
	}

	schemaDefs, sharedTables, err := anatomySchema(root)
	if err != nil {
		return AnatomyModel{}, err
	}
	tableSources := anatomyTableSources(root)
	coreTables := loadCoreTableSet()
	sharedSet := make(map[string]bool, len(sharedTables))
	for _, st := range sharedTables {
		sharedSet[st] = true
	}

	// Build SQL table nodes + handle->SQL map
	handleToSQL := make(map[string]string, len(schemaDefs))
	tableMap := make(map[string]*AnatomyTable, len(schemaDefs))
	for name, def := range schemaDefs {
		handle, _ := tableNames(name)
		handleToSQL[handle] = name
		scope := "tenant"
		switch {
		case coreTables[name]:
			scope = "runtime"
		case sharedSet[name]:
			scope = "shared"
		case !def.protected && !def.view:
			scope = "shared"
		}
		kind := "table"
		if def.view {
			kind = "view"
		}
		tbl := buildSQLAnatomyTable(name, handle, kind, scope, def)
		tbl.File, tbl.Line = tableSources[name].File, tableSources[name].Line
		tableMap[name] = tbl
	}

	// Summarize all functions across loaded feature & lib packages
	summaries := summarizeWorkspacePackages(allPkgs, modulePath, handleToSQL)

	// Index OpenAPI operations by operationId
	opByID := indexOpenAPIOperations(openapiDoc)

	// Walk features
	entries, err := os.ReadDir(featuresDir)
	if err != nil {
		return AnatomyModel{}, err
	}
	features := make([]AnatomyFeature, 0, len(entries))
	edgeMap := map[string]*AnatomyEdge{}
	addEdge := func(from, to, kind string, ops tableOpMask, via []string, file string) {
		key := from + "->" + to + ":" + kind
		ed, ok := edgeMap[key]
		if !ok {
			ed = &AnatomyEdge{From: from, To: to, Kind: kind, File: file}
			edgeMap[key] = ed
		}
		if ops != 0 {
			existing := maskFromOps(ed.Ops) | ops
			ed.Ops = existing.list()
		}
		for _, v := range via {
			if !slices.Contains(ed.Via, v) {
				ed.Via = append(ed.Via, v)
			}
		}
	}

	topicSet := map[string]bool{} // topic -> internal
	svcSet := map[string]bool{}
	featureLocks := map[string][]string{} // featureID -> ordered locked/mutated tables

	ensureDocTable := func(name, kind string) {
		if name == "" {
			return
		}
		if _, exists := tableMap[name]; exists {
			return
		}
		scope := "tenant"
		if sharedSet[name] {
			scope = "shared"
		}
		tableMap[name] = &AnatomyTable{
			ID:     "t:" + name,
			Name:   name,
			Domain: inferDomain(name),
			Kind:   kind,
			Scope:  scope,
			RLS:    scope == "tenant",
		}
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		featDir := filepath.Join(featuresDir, entry.Name())
		manifestPath := filepath.Join(featDir, "feature.json")
		raw, readErr := os.ReadFile(filepath.Clean(manifestPath))
		if errors.Is(readErr, os.ErrNotExist) {
			continue
		}
		if readErr != nil {
			return AnatomyModel{}, readErr
		}
		var feat anatomyManifest
		if unmarshalErr := json.Unmarshal(raw, &feat); unmarshalErr != nil {
			return AnatomyModel{}, fmt.Errorf("%s: %w", manifestPath, unmarshalErr)
		}
		if feat.Kind == "" {
			feat.Kind = "http"
		}
		if feat.Kind == "http" && feat.Work == "" {
			feat.Work = "steps"
		}

		featID := "f:" + entry.Name()
		scope := "tenant"
		switch {
		case feat.Fanout == "tenants":
			scope = "fanout"
		case feat.Tenant != nil && feat.Tenant.From == "none":
			scope = "regional"
		case feat.Kind == "schedule" && feat.Scope == "region":
			scope = "regional"
		}
		auth := feat.Kind
		switch feat.Kind {
		case "http", "saga", "flow":
			if feat.Auth != nil && feat.Auth.kind() == "hmac" {
				auth = "hmac"
			} else {
				auth = "bearer"
			}
		case "consumer", "projection":
			if feat.Ingress.Kind == "push" {
				auth = "push"
			} else {
				auth = "queue"
			}
		}

		invariants := collectInvariants(&feat)
		retries := 0
		if feat.Retries != nil {
			retries = *feat.Retries
		} else if feat.Isolation == "serializable" {
			retries = 3
		}
		calls := slices.Sorted(maps.Keys(feat.Calls))
		for _, c := range calls {
			svcSet[c] = true
			addEdge(featID, "s:"+c, "service", 0, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
		}
		pubTopics := slices.Sorted(maps.Keys(feat.Publish))
		for _, topic := range pubTopics {
			sinks := feat.Publish[topic]
			if len(sinks) == 0 {
				if _, seen := topicSet[topic]; !seen {
					topicSet[topic] = true
				}
			} else {
				topicSet[topic] = false
			}
			addEdge(featID, "e:"+topic, "publish", 0, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
			for _, sk := range sinks {
				addEdge("e:"+topic, "k:"+sk, "sink", 0, nil, "outbox/sinks.json")
			}
		}
		if feat.Topic != "" {
			if _, seen := topicSet[feat.Topic]; !seen {
				topicSet[feat.Topic] = false
			}
			edgeKind := "consume"
			if feat.Kind == "projection" {
				edgeKind = "project"
			}
			addEdge("e:"+feat.Topic, featID, edgeKind, 0, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
		}
		if feat.Kind == "flow" && feat.Completion.Topic != "" {
			if _, seen := topicSet[feat.Completion.Topic]; !seen {
				topicSet[feat.Completion.Topic] = false
			}
			addEdge("e:"+feat.Completion.Topic, featID, "flow_event", 0, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
		}
		if feat.Replay != nil && feat.Replay.Sink != "" {
			addEdge(featID, "k:"+feat.Replay.Sink, "sink", 0, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
		}

		// Declarative table edges from feature.json
		tableOps := map[string]tableOpMask{}
		tableVia := map[string][]string{}
		mergeOp := func(tbl string, mask tableOpMask, via string) {
			if tbl == "" {
				return
			}
			tableOps[tbl] |= mask
			if via != "" && !slices.Contains(tableVia[tbl], via) {
				tableVia[tbl] = append(tableVia[tbl], via)
			}
		}

		if feat.Resource != nil {
			switch {
			case feat.Resource.Row != "":
				m := opRead
				switch feat.Work {
				case "apply":
					m |= opWriteCAS
				case "claim":
					m |= opLock | opWriteCAS
				}
				mergeOp(feat.Resource.Row, m, "")
			case feat.Resource.Table != "":
				ensureDocTable(feat.Resource.Table, "document")
				m := opRead
				switch feat.Work {
				case "apply":
					m |= opWriteCAS
				case "claim":
					m |= opLock | opWriteCAS
				}
				mergeOp(feat.Resource.Table, m, "")
			case feat.Resource.View != "":
				ensureDocTable(feat.Resource.View, "projection")
				mergeOp(feat.Resource.View, opRead, "")
			}
		}
		if feat.List != nil && feat.List.Row != "" {
			mergeOp(feat.List.Row, opRead, "")
		}
		if feat.Source != nil && feat.Source.Row != "" {
			mergeOp(feat.Source.Row, opRead|opLock, "")
		}
		if feat.Kind == "projection" && feat.View != "" {
			ensureDocTable(feat.View, "projection")
			mergeOp(feat.View, opWriteUpsert, "")
		}
		var guardInfo *AnatomyGuard
		if feat.Guard != nil && feat.Guard.Row != "" {
			revAge := ""
			if feat.Review != nil {
				revAge = feat.Review.MaxAge
			}
			guardInfo = &AnatomyGuard{
				Row:          feat.Guard.Row,
				Columns:      slices.Clone(feat.Guard.Columns),
				MaxAge:       feat.MaxAge,
				ReviewMaxAge: revAge,
			}
			addEdge(featID, "t:"+feat.Guard.Row, "guard", opGuard, nil, filepath.ToSlash(filepath.Join("features", entry.Name(), "feature.json")))
		}

		// Transitive AST table edges + Authorize check
		absFeatDir, _ := filepath.Abs(featDir)
		featPkg := pkgByDir[filepath.Clean(absFeatDir)]
		authorizeNoop := false
		if featPkg != nil {
			authorizeNoop = isAuthorizeNoop(featPkg)
			astOps, astVia, lockOrder := collectFeatureTableAccess(featPkg, summaries)
			for tbl, m := range astOps {
				ensureDocTable(tbl, "document")
				mergeOp(tbl, m, "")
				for _, v := range astVia[tbl] {
					mergeOp(tbl, 0, v)
				}
			}
			if len(lockOrder) >= 2 {
				featureLocks[featID] = lockOrder
			}
		}

		primaryTable := ""
		for _, tbl := range slices.Sorted(maps.Keys(tableOps)) {
			if primaryTable == "" {
				primaryTable = tbl
			}
			ensureDocTable(tbl, "document")
			slices.Sort(tableVia[tbl])
			addEdge(featID, "t:"+tbl, "table", tableOps[tbl], tableVia[tbl], filepath.ToSlash(filepath.Join("features", entry.Name(), "contracts.go")))
		}

		sagaSteps := make([]string, 0, len(feat.Steps))
		for _, st := range feat.Steps {
			sagaSteps = append(sagaSteps, st.Name)
		}

		endpoints := extractFeatureEndpoints(entry.Name(), &feat, opByID)
		domain := inferFeatureDomain(entry.Name(), primaryTable, endpoints)

		af := AnatomyFeature{
			ID:            featID,
			Name:          entry.Name(),
			Domain:        domain,
			Kind:          feat.Kind,
			Work:          feat.Work,
			Scope:         scope,
			Auth:          auth,
			RequireMFA:    feat.RequireMFA,
			MaxAuthAge:    feat.MaxAuthAge,
			Roles:         feat.Roles,
			Permission:    feat.Permission,
			Isolation:     feat.Isolation,
			Retries:       retries,
			Invariants:    invariants,
			Calls:         calls,
			Publish:       pubTopics,
			Topic:         feat.Topic,
			Guard:         guardInfo,
			SagaSteps:     sagaSteps,
			AuditAction:   feat.Audit.Action,
			AuthorizeNoop: authorizeNoop,
			File:          filepath.ToSlash(filepath.Join("features", entry.Name(), "contracts.go")),
			Endpoints:     endpoints,
		}
		af.Fingerprint = shortFingerprint(af)
		features = append(features, af)
	}
	slices.SortFunc(features, func(a, b AnatomyFeature) int { return strings.Compare(a.Name, b.Name) })
	featByID := make(map[string]*AnatomyFeature, len(features))
	for i := range features {
		featByID[features[i].ID] = &features[i]
	}

	// Add FK edges & Tarjan SCC cyclic-FK detection
	fkAdj := map[string][]string{}
	for _, tbl := range tableMap {
		for _, fk := range tbl.FKs {
			if _, ok := tableMap[fk.To]; !ok {
				continue
			}
			fkAdj[tbl.Name] = append(fkAdj[tbl.Name], fk.To)
			addEdge("t:"+tbl.Name, "t:"+fk.To, "fk", 0, nil, "store/migrations")
		}
	}
	cyclicGroups := tarjanSCC(fkAdj)
	cyclicSet := map[string]bool{}
	for _, grp := range cyclicGroups {
		for _, name := range grp {
			cyclicSet[name] = true
		}
	}
	for _, tbl := range tableMap {
		if cyclicSet[tbl.Name] {
			tbl.CyclicFK = true
		}
		for i := range tbl.FKs {
			if cyclicSet[tbl.Name] && cyclicSet[tbl.FKs[i].To] {
				tbl.FKs[i].Cyclic = true
			}
		}
	}

	// Compute per-table contention hazards, readers/writers, heat score, and findings
	edges := make([]AnatomyEdge, 0, len(edgeMap))
	for _, ed := range edgeMap {
		slices.Sort(ed.Via)
		ed.Fingerprint = shortFingerprint(ed)
		edges = append(edges, *ed)
	}
	slices.SortFunc(edges, func(a, b AnatomyEdge) int {
		if a.Kind != b.Kind {
			return strings.Compare(a.Kind, b.Kind)
		}
		if a.From != b.From {
			return strings.Compare(a.From, b.From)
		}
		return strings.Compare(a.To, b.To)
	})

	findings := computeContentionAndFindings(tableMap, featByID, edges, cyclicGroups, featureLocks, topicSet)
	for _, entry := range auditReport.TrustedBase {
		if entry.Category == "transitive_effect" {
			findings = append(findings, AnatomyFinding{Severity: "HIGH", Category: "transitive-effect", Feature: entry.Feature, Code: "transitive-effect", Title: entry.Detail, Detail: fmt.Sprintf("%s:%d", entry.File, entry.Line), Targets: []string{"f:" + entry.Feature}})
		}
	}

	tables := make([]AnatomyTable, 0, len(tableMap))
	for _, name := range slices.Sorted(maps.Keys(tableMap)) {
		t := tableMap[name]
		if t.Scope == "runtime" && t.Readers == 0 && t.Writers == 0 {
			continue
		}
		t.Fingerprint = shortFingerprint(t)
		tables = append(tables, *t)
	}

	sinks := make([]AnatomySink, 0, len(sinksCatalog))
	for _, name := range slices.Sorted(maps.Keys(sinksCatalog)) {
		sk := sinksCatalog[name]
		sinks = append(sinks, AnatomySink{ID: "k:" + name, Name: name, Type: sk.Type, Handle: sk.Handle})
	}

	extSvcs := make([]AnatomyExternalService, 0, len(svcSet))
	for _, name := range slices.Sorted(maps.Keys(svcSet)) {
		proto := readServiceProtocol(root, name)
		extSvcs = append(extSvcs, AnatomyExternalService{ID: "s:" + name, Name: name, Protocol: proto})
	}

	topics := make([]AnatomyTopic, 0, len(topicSet))
	for _, name := range slices.Sorted(maps.Keys(topicSet)) {
		topics = append(topics, AnatomyTopic{ID: "e:" + name, Name: name, Internal: topicSet[name]})
	}

	model := AnatomyModel{
		Version:  1,
		Service:  modulePath,
		Audit:    auditReport,
		Tables:   tables,
		Features: features,
		Edges:    edges,
		Sinks:    sinks,
		Services: extSvcs,
		Topics:   topics,
		Findings: findings,
		Schemas:  openapiDoc.Components.Schemas,
	}
	journeyRoot, err := filepath.Abs(root)
	if err != nil {
		return AnatomyModel{}, err
	}
	journeyFeaturesDir, err := filepath.Abs(featuresDir)
	if err != nil {
		return AnatomyModel{}, err
	}
	report, js, err := buildJourneyReport(journeyRoot, journeyFeaturesDir)
	if err != nil {
		return AnatomyModel{}, err
	}
	if len(js) > 0 {
		slices.SortStableFunc(js, func(a, b journey.Journey) int {
			if n := strings.Compare(a.ID, b.ID); n != 0 {
				return n
			}
			return strings.Compare(a.Version, b.Version)
		})
		model.Journeys, model.JourneyReport = js, &report
		for i := range model.Features {
			f := &model.Features[i]
			for _, j := range js {
				if binding, ok := j.Bindings[f.Name]; ok && binding.Kind != "external" {
					f.Journeys = append(f.Journeys, j.ID+"@"+j.Version)
				}
			}
			slices.Sort(f.Journeys)
			f.Journeys = slices.Compact(f.Journeys)
		}
		for _, d := range report.Diagnostics {
			if d.Severity != "ERROR" {
				continue
			}
			f := AnatomyFinding{Category: "journey", Severity: "HIGH", Code: d.Code, Title: d.JourneyID + "@" + d.Version + ": " + d.Code, Detail: d.Message, Targets: []string{}}
			if _, ok := featByID["f:"+d.Binding]; ok {
				f.Feature, f.Targets = d.Binding, []string{"f:" + d.Binding}
			}
			model.Findings = append(model.Findings, f)
		}
		sortAnatomyFindings(model.Findings)
	}
	model.Fingerprint = shortFingerprint(model)
	return model, nil
}

func loadCoreTableSet() map[string]bool {
	coreSQL, err := migrationSQL(migrations.Files, "*.sql")
	if err != nil {
		return map[string]bool{}
	}
	coreDefs, err := tableSchema(coreSQL)
	if err != nil {
		return map[string]bool{}
	}
	delete(coreDefs, "tenants")
	out := make(map[string]bool, len(coreDefs))
	for name := range coreDefs {
		out[name] = true
	}
	return out
}

func buildSQLAnatomyTable(name, handle, kind, scope string, def *tableDefinition) *AnatomyTable {
	pkCols := tableKey(def)
	pkSet := make(map[string]bool, len(pkCols))
	for _, c := range pkCols {
		pkSet[c] = true
	}
	guardedSet := make(map[string]bool, len(def.guarded))
	for _, c := range def.guarded {
		guardedSet[c] = true
	}

	// Build indexes first so we can check FK index coverage
	indexes := make([]AnatomyIndex, 0, len(def.indexes))
	indexPrefixes := make([][]string, 0, len(def.indexes)+1)
	if len(pkCols) > 0 {
		indexPrefixes = append(indexPrefixes, pkCols)
	}
	for _, ix := range def.indexes {
		cols := make([]string, 0, len(ix.IndexParams))
		for _, p := range ix.IndexParams {
			if colName := p.GetIndexElem().GetName(); colName != "" {
				cols = append(cols, colName)
			}
		}
		if len(cols) == 0 {
			continue
		}
		indexes = append(indexes, AnatomyIndex{
			Name:    ix.Idxname,
			Cols:    cols,
			Method:  ix.AccessMethod,
			Unique:  ix.Unique,
			Partial: ix.WhereClause != nil,
		})
		if ix.WhereClause == nil {
			indexPrefixes = append(indexPrefixes, cols)
		}
	}
	slices.SortFunc(indexes, func(a, b AnatomyIndex) int { return strings.Compare(a.Name, b.Name) })

	// Collect FKs from table-level constraints and column-level constraints
	fkByCol := map[string]string{}
	fks := make([]AnatomyFK, 0)
	addFK := func(cols []string, c *pgquery.Constraint) {
		target := ""
		if c.Pktable != nil {
			target = c.Pktable.Relname
		}
		if target == "" || len(cols) == 0 {
			return
		}
		toCols := sqlNames(c.PkAttrs)
		if len(toCols) == 0 {
			toCols = []string{"id"}
		}
		fk := AnatomyFK{
			Cols:       cols,
			To:         target,
			ToCols:     toCols,
			OnDelete:   fkActionName(c.FkDelAction),
			Deferrable: c.Deferrable,
			Indexed:    hasLeadingIndex(indexPrefixes, cols),
		}
		fks = append(fks, fk)
		for idx, col := range cols {
			if col == "tenant" && len(cols) > 1 {
				continue
			}
			tcol := toCols[0]
			if idx < len(toCols) {
				tcol = toCols[idx]
			}
			fkByCol[col] = target + "." + tcol
		}
	}

	for _, c := range def.constraints {
		if c.Contype == pgquery.ConstrType_CONSTR_FOREIGN {
			addFK(sqlNames(c.FkAttrs), c)
		}
	}

	colNames := def.columnOrder
	if len(colNames) == 0 {
		colNames = slices.Sorted(maps.Keys(def.columns))
	}
	columns := make([]AnatomyColumn, 0, len(colNames))
	hasPostGIS := false
	for _, cname := range colNames {
		col := def.columns[cname]
		if col == nil {
			continue
		}
		notNull := pkSet[cname]
		for _, c := range col.Constraints {
			if c.GetConstraint() == nil {
				continue
			}
			cc := c.GetConstraint()
			if cc.Contype == pgquery.ConstrType_CONSTR_NOTNULL || cc.Contype == pgquery.ConstrType_CONSTR_PRIMARY {
				notNull = true
			}
			if cc.Contype == pgquery.ConstrType_CONSTR_FOREIGN {
				addFK([]string{cname}, cc)
			}
		}
		sqlType, spatial, srid := formatSQLType(col.TypeName)
		if def.spatial[cname] {
			spatial = true
		}
		if spatial {
			hasPostGIS = true
		}
		columns = append(columns, AnatomyColumn{
			Name:    cname,
			Type:    sqlType,
			NotNull: notNull,
			PK:      pkSet[cname],
			FK:      fkByCol[cname],
			Default: formatDefault(def.defaults[cname]),
			Guarded: guardedSet[cname],
			Spatial: spatial,
			SRID:    srid,
		})
	}
	slices.SortFunc(fks, func(a, b AnatomyFK) int {
		if a.To != b.To {
			return strings.Compare(a.To, b.To)
		}
		return strings.Compare(strings.Join(a.Cols, ","), strings.Join(b.Cols, ","))
	})

	return &AnatomyTable{
		ID:      "t:" + name,
		Name:    name,
		Handle:  handle,
		Domain:  inferDomain(name),
		Kind:    kind,
		Scope:   scope,
		RLS:     def.protected,
		PostGIS: hasPostGIS,
		PK:      pkCols,
		Guarded: slices.Clone(def.guarded),
		Columns: columns,
		FKs:     fks,
		Indexes: indexes,
	}
}

func formatSQLType(tn *pgquery.TypeName) (string, bool, int) {
	if tn == nil {
		return "unknown", false, 0
	}
	parts := sqlNames(tn.Names)
	raw := ""
	if len(parts) > 0 {
		raw = parts[len(parts)-1]
	}
	switch raw {
	case "int8":
		raw = "bigint"
	case "int4":
		raw = "integer"
	case "int2":
		raw = "smallint"
	case "bool":
		raw = "boolean"
	case "float8":
		raw = "double precision"
	case "float4":
		raw = "real"
	case "varchar":
		raw = "text"
	}
	spatial := strings.EqualFold(raw, "geometry") || strings.EqualFold(raw, "geography")
	srid := 0
	if spatial && len(tn.Typmods) >= 2 {
		if v := tn.Typmods[1].GetAConst().GetIval(); v != nil {
			srid = int(v.Ival)
		}
	}
	if len(tn.ArrayBounds) > 0 {
		raw += "[]"
	}
	return raw, spatial, srid
}

func formatDefault(node *pgquery.Node) string {
	if node == nil {
		return ""
	}
	if tenantDefault(node) {
		return "current_setting('app.tenant')"
	}
	if ac := node.GetAConst(); ac != nil {
		switch {
		case ac.GetIval() != nil:
			return strconv.Itoa(int(ac.GetIval().Ival))
		case ac.GetSval() != nil:
			return ac.GetSval().Sval
		case ac.GetBoolval() != nil:
			if ac.GetBoolval().Boolval {
				return "true"
			}
			return "false"
		}
	}
	if fc := node.GetFuncCall(); fc != nil {
		return strings.Join(sqlNames(fc.Funcname), ".") + "()"
	}
	return ""
}

func fkActionName(code string) string {
	switch strings.ToLower(code) {
	case "c":
		return "CASCADE"
	case "r":
		return "RESTRICT"
	case "n":
		return "SET NULL"
	case "d":
		return "SET DEFAULT"
	default:
		return ""
	}
}

func hasLeadingIndex(indexes [][]string, cols []string) bool {
	if len(cols) == 0 {
		return true
	}
	nonTenant := make([]string, 0, len(cols))
	for _, c := range cols {
		if c != "tenant" {
			nonTenant = append(nonTenant, c)
		}
	}
	for _, ix := range indexes {
		if sliceHasPrefix(ix, cols) || (len(nonTenant) > 0 && sliceHasPrefix(ix, nonTenant)) {
			return true
		}
		if len(ix) > 1 && ix[0] == "tenant" && len(nonTenant) > 0 && sliceHasPrefix(ix[1:], nonTenant) {
			return true
		}
	}
	return false
}

func sliceHasPrefix(full, prefix []string) bool {
	if len(prefix) > len(full) {
		return false
	}
	for i := range prefix {
		if full[i] != prefix[i] {
			return false
		}
	}
	return true
}

func summarizeWorkspacePackages(pkgs []*packages.Package, modulePath string, handleToSQL map[string]string) map[*types.Func]*funcSummary {
	out := map[*types.Func]*funcSummary{}
	tablesImport := modulePath + "/store/tables"
	libPrefix := modulePath + "/lib/"

	for _, pkg := range pkgs {
		if pkg == nil || pkg.TypesInfo == nil {
			continue
		}
		for i, file := range pkg.Syntax {
			if i < len(pkg.GoFiles) {
				base := filepath.Base(pkg.GoFiles[i])
				if base == "zz_generated.go" || strings.HasSuffix(base, "_test.go") {
					continue
				}
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil || fn.Name == nil {
					continue
				}
				obj, ok := pkg.TypesInfo.Defs[fn.Name].(*types.Func)
				if !ok {
					continue
				}
				sum := &funcSummary{
					pkgPath:   pkg.PkgPath,
					name:      fn.Name.Name,
					directOps: map[string]tableOpMask{},
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					// Check tables.<Handle>.<Method>(...)
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						if tbl, mask := classifyTableCall(sel, call.Args, pkg.TypesInfo, tablesImport, handleToSQL); tbl != "" && mask != 0 {
							sum.directOps[tbl] |= mask
							if mask.isMutating() && !slices.Contains(sum.lockOrder, tbl) {
								sum.lockOrder = append(sum.lockOrder, tbl)
							}
						}
						// Track callee in same pkg or lib/...
						if callee := resolveCalleeFunc(sel, pkg.TypesInfo); callee != nil && callee.Pkg() != nil {
							cp := callee.Pkg().Path()
							if cp == pkg.PkgPath || strings.HasPrefix(cp, libPrefix) {
								sum.callees = append(sum.callees, callee)
							}
						}
					} else if ident, ok := call.Fun.(*ast.Ident); ok {
						if callee, ok := pkg.TypesInfo.Uses[ident].(*types.Func); ok && callee.Pkg() != nil && callee.Pkg().Path() == pkg.PkgPath {
							sum.callees = append(sum.callees, callee)
						}
					}
					return true
				})
				out[obj] = sum
			}
		}
	}
	return out
}

func classifyTableCall(sel *ast.SelectorExpr, args []ast.Expr, info *types.Info, tablesImport string, handleToSQL map[string]string) (string, tableOpMask) {
	method := sel.Sel.Name
	// Relational tables.<Handle>.<Method>
	if recv, ok := sel.X.(*ast.SelectorExpr); ok {
		if pkgIdent, ok := recv.X.(*ast.Ident); ok {
			if pkgName, ok := info.Uses[pkgIdent].(*types.PkgName); ok && pkgName.Imported().Path() == tablesImport {
				sqlName := handleToSQL[recv.Sel.Name]
				if sqlName == "" {
					sqlName = strings.ToLower(recv.Sel.Name)
				}
				switch method {
				case "Get", "Find", "Each", "Count", "Keys", "PreparePage":
					return sqlName, opRead
				case "GetForUpdate", "MatchForUpdate":
					return sqlName, opLock | opRead
				case "Put":
					return sqlName, classifyPutExpected(args, 3)
				case "Replace":
					return sqlName, opReplace
				case "Delete", "DeleteWhere":
					return sqlName, opDelete
				}
			}
		}
		// Document store env.Tx.<Method>("doc-table", ...)
		if recv.Sel.Name == "Tx" && len(args) > 0 {
			if docName, ok := stringConstArg(args[0], info); ok && docName != "" {
				switch method {
				case "Get", "Scan":
					return docName, opRead
				case "Lock":
					return docName, opLock
				case "Put":
					return docName, classifyPutExpected(args, 3)
				case "Delete":
					return docName, opDelete
				}
			}
		}
	}
	return "", 0
}

func classifyPutExpected(args []ast.Expr, idx int) tableOpMask {
	if idx >= len(args) {
		return opWriteCAS
	}
	if sel, ok := args[idx].(*ast.SelectorExpr); ok {
		switch sel.Sel.Name {
		case "Absent":
			return opWriteInsert
		case "Any":
			return opWriteUpsert
		}
	}
	return opWriteCAS
}

func stringConstArg(expr ast.Expr, info *types.Info) (string, bool) {
	if tv, ok := info.Types[expr]; ok && tv.Value != nil && tv.Value.Kind() == constant.String {
		return constant.StringVal(tv.Value), true
	}
	return "", false
}

func resolveCalleeFunc(sel *ast.SelectorExpr, info *types.Info) *types.Func {
	if s, ok := info.Selections[sel]; ok {
		if fn, ok := s.Obj().(*types.Func); ok {
			return fn
		}
	}
	if fn, ok := info.Uses[sel.Sel].(*types.Func); ok {
		return fn
	}
	return nil
}

func collectFeatureTableAccess(featPkg *packages.Package, summaries map[*types.Func]*funcSummary) (map[string]tableOpMask, map[string][]string, []string) {
	ops := map[string]tableOpMask{}
	via := map[string][]string{}
	var lockOrder []string
	visited := map[*types.Func]bool{}

	var dfs func(fn *types.Func, helperLabel string)
	dfs = func(fn *types.Func, helperLabel string) {
		if visited[fn] {
			return
		}
		visited[fn] = true
		sum := summaries[fn]
		if sum == nil {
			return
		}
		for tbl, m := range sum.directOps {
			ops[tbl] |= m
			if helperLabel != "" && !slices.Contains(via[tbl], helperLabel) {
				via[tbl] = append(via[tbl], helperLabel)
			}
		}
		for _, tbl := range sum.lockOrder {
			if !slices.Contains(lockOrder, tbl) {
				lockOrder = append(lockOrder, tbl)
			}
		}
		for _, callee := range sum.callees {
			nextVia := helperLabel
			if callee.Pkg() != nil && callee.Pkg().Path() != featPkg.PkgPath {
				nextVia = filepath.Base(callee.Pkg().Path()) + "." + callee.Name()
			}
			dfs(callee, nextVia)
		}
	}

	scope := featPkg.Types.Scope()
	for _, name := range scope.Names() {
		if fn, ok := scope.Lookup(name).(*types.Func); ok {
			dfs(fn, "")
		}
	}
	return ops, via, lockOrder
}

func isAuthorizeNoop(featPkg *packages.Package) bool {
	for i, file := range featPkg.Syntax {
		if i < len(featPkg.GoFiles) && filepath.Base(featPkg.GoFiles[i]) == "zz_generated.go" {
			continue
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Name == nil || fn.Name.Name != "Authorize" || fn.Body == nil {
				continue
			}
			if len(fn.Body.List) == 1 {
				if ret, ok := fn.Body.List[0].(*ast.ReturnStmt); ok && len(ret.Results) == 1 {
					if id, ok := ret.Results[0].(*ast.Ident); ok && id.Name == "nil" {
						return true
					}
				}
			}
		}
	}
	return false
}

func computeContentionAndFindings(
	tableMap map[string]*AnatomyTable,
	featByID map[string]*AnatomyFeature,
	edges []AnatomyEdge,
	cyclicGroups [][]string,
	featureLocks map[string][]string,
	topicSet map[string]bool,
) []AnatomyFinding {
	findings := make([]AnatomyFinding, 0)
	readersByTable := map[string]map[string]bool{}
	writersByTable := map[string]map[string]bool{}
	deletersByTable := map[string][]string{}

	for _, ed := range edges {
		if ed.Kind != "table" && ed.Kind != "guard" {
			continue
		}
		tName := strings.TrimPrefix(ed.To, "t:")
		tbl := tableMap[tName]
		feat := featByID[ed.From]
		if tbl == nil || feat == nil {
			continue
		}
		if readersByTable[tName] == nil {
			readersByTable[tName] = map[string]bool{}
			writersByTable[tName] = map[string]bool{}
		}
		m := maskFromOps(ed.Ops)
		if ed.Kind == "guard" || m&opGuard != 0 {
			tbl.Hazards.Guard++
			writersByTable[tName][feat.Name] = true
		}
		if m&opRead != 0 && !m.isMutating() {
			readersByTable[tName][feat.Name] = true
		}
		if m.isMutating() {
			writersByTable[tName][feat.Name] = true
		}
		if m&opLock != 0 {
			tbl.Hazards.Lock++
		}
		if m&opReplace != 0 {
			tbl.Hazards.Replace++
			deletersByTable[tName] = append(deletersByTable[tName], feat.Name)
		}
		if m&opDelete != 0 {
			deletersByTable[tName] = append(deletersByTable[tName], feat.Name)
		}
		if m&opWriteCAS != 0 || feat.Work == "apply" {
			tbl.Hazards.OCC++
		}
		if m&opWriteUpsert != 0 {
			tbl.Hazards.Upsert++
		}
		if feat.Work == "claim" {
			tbl.Hazards.Claim++
		}
		if feat.Isolation == "serializable" {
			tbl.Hazards.Serializable++
		}
		if feat.Scope == "fanout" {
			tbl.Hazards.Fanout++
		}
		if len(feat.Calls) > 0 {
			tbl.Hazards.OutsideTx++
		}
	}

	// Build ON DELETE CASCADE reachability to guarded children
	cascadeChildren := map[string][]string{}
	for _, tbl := range tableMap {
		for _, fk := range tbl.FKs {
			if fk.OnDelete == "CASCADE" {
				cascadeChildren[fk.To] = append(cascadeChildren[fk.To], tbl.Name)
			}
		}
	}
	for _, children := range cascadeChildren {
		slices.Sort(children)
	}

	// Lock-order deadlock cycle detection (A->B vs B->A across features)
	lockEdgeOwners := map[string][]string{} // "A->B" -> features
	for _, featID := range slices.Sorted(maps.Keys(featureLocks)) {
		order := featureLocks[featID]
		for i := range order {
			for j := i + 1; j < len(order); j++ {
				if order[i] == order[j] {
					continue
				}
				k := order[i] + "->" + order[j]
				lockEdgeOwners[k] = append(lockEdgeOwners[k], featID)
			}
		}
	}
	deadlockTables := map[string]bool{}
	seenPair := map[string]bool{}
	for _, k := range slices.Sorted(maps.Keys(lockEdgeOwners)) {
		a, b, _ := strings.Cut(k, "->")
		rev := b + "->" + a
		pairKey := a + "|" + b
		if a > b {
			pairKey = b + "|" + a
		}
		if revOwners, ok := lockEdgeOwners[rev]; ok && !seenPair[pairKey] {
			seenPair[pairKey] = true
			deadlockTables[a] = true
			deadlockTables[b] = true
			findings = append(findings, AnatomyFinding{
				Severity: "CRITICAL",
				Code:     "DEADLOCK_40P01_CYCLE",
				Title:    fmt.Sprintf("Opposite lock/write order between %s and %s", a, b),
				Detail:   fmt.Sprintf("%s mutates %s before %s, while %s mutates %s before %s.", strings.TrimPrefix(lockEdgeOwners[k][0], "f:"), a, b, strings.TrimPrefix(revOwners[0], "f:"), b, a),
				Targets:  []string{"t:" + a, "t:" + b, lockEdgeOwners[k][0], revOwners[0]},
			})
		}
	}

	for _, name := range slices.Sorted(maps.Keys(tableMap)) {
		tbl := tableMap[name]
		tbl.Readers = len(readersByTable[name])
		tbl.Writers = len(writersByTable[name])
		h := tbl.Hazards
		hasGuard := h.Guard > 0 || len(tbl.Guarded) > 0

		score := 0
		if hasGuard && h.Replace > 0 {
			score += 25
			findings = append(findings, AnatomyFinding{
				Severity: "CRITICAL",
				Code:     "GUARD_MERGE_BLOCK",
				Title:    "Flow guard collides with bulk MERGE Replace on " + name,
				Detail:   fmt.Sprintf("Any open flow guarding %s (%s) aborts tables.%s.Replace with SC409 ErrGuarded.", name, strings.Join(tbl.Guarded, ", "), tbl.Handle),
				Targets:  []string{tbl.ID},
			})
		}
		if deadlockTables[name] {
			score += 20
		}
		if h.Serializable > 0 && (tbl.Writers >= 2 || h.Replace > 0 || h.Fanout > 0) {
			score += 15
			findings = append(findings, AnatomyFinding{
				Severity: "HIGH",
				Code:     "SSI_HOT_CONTENTION",
				Title:    "Serializable SSI contention on " + name,
				Detail:   fmt.Sprintf("%d serializable feature(s) contend with %d writer(s) on %s (40001 retries active).", h.Serializable, tbl.Writers, name),
				Targets:  []string{tbl.ID},
			})
		}
		if tbl.Scope == "shared" && tbl.Writers > 0 {
			score += 15
			findings = append(findings, AnatomyFinding{
				Severity: "HIGH",
				Code:     "SHARED_MUTABLE",
				Title:    fmt.Sprintf("Shared non-tenant table %s has %d writer(s)", name, tbl.Writers),
				Detail:   "Shared tables have no tenant partition key; concurrent writes across tenants contend on the same rows.",
				Targets:  []string{tbl.ID},
			})
		}
		if h.OCC > 0 && (h.Upsert > 0 || h.Replace > 0) {
			score += 12
			findings = append(findings, AnatomyFinding{
				Severity: "HIGH",
				Code:     "OCC_CLOBBER_STORM",
				Title:    fmt.Sprintf("Optimistic If-Match/CAS writers share %s with unconditional upserts/Replace", name),
				Detail:   "platform.Any upserts and MERGE Replace unconditionally bump version and can trigger 412 storms for ETag writers.",
				Targets:  []string{tbl.ID},
			})
		}
		if len(deletersByTable[name]) > 0 {
			if guardedChild := findCascadeGuardedChild(name, cascadeChildren, tableMap); guardedChild != "" {
				score += 10
				findings = append(findings, AnatomyFinding{
					Severity: "CRITICAL",
					Code:     "CASCADE_INTO_GUARDED",
					Title:    fmt.Sprintf("ON DELETE CASCADE from %s reaches guarded table %s", name, guardedChild),
					Detail:   fmt.Sprintf("Deleting from %s cascades into guarded child %s and can fail with SC409 ErrGuarded.", name, guardedChild),
					Targets:  []string{tbl.ID, "t:" + guardedChild},
				})
			}
		}
		if tbl.RLS && tbl.PostGIS {
			findings = append(findings, AnatomyFinding{
				Severity: "MEDIUM",
				Code:     "POSTGIS_RLS_SEQSCAN",
				Title:    fmt.Sprintf("PostGIS spatial column on FORCE RLS table %s (D-54)", name),
				Detail:   "Non-leakproof PostGIS overlap operators run as bounded per-tenant sequential scans under PostgreSQL 17 FORCE RLS.",
				Targets:  []string{tbl.ID},
			})
		}
		for _, fk := range tbl.FKs {
			if !fk.Indexed && tbl.Scope != "runtime" && fk.To != "tenants" {
				findings = append(findings, AnatomyFinding{
					Severity: "MEDIUM",
					Code:     "UNINDEXED_FK",
					Title:    fmt.Sprintf("Unindexed FK %s(%s) -> %s", name, strings.Join(fk.Cols, ","), fk.To),
					Detail:   "Missing leading index on FK local columns can amplify parent DELETE/Replace scans.",
					Targets:  []string{tbl.ID, "t:" + fk.To},
				})
			}
		}
		if tbl.Scope != "runtime" && tbl.Kind == "table" {
			if tbl.Readers == 0 && tbl.Writers == 0 {
				findings = append(findings, AnatomyFinding{
					Severity: "INFO",
					Code:     "ORPHAN_TABLE",
					Title:    fmt.Sprintf("Schema table %s has no static feature references", name),
					Detail:   "Defined in SQL migrations without direct or lib-transitive table handle calls.",
					Targets:  []string{tbl.ID},
				})
			} else if tbl.Writers > 0 && tbl.Readers == 0 {
				findings = append(findings, AnatomyFinding{
					Severity: "INFO",
					Code:     "WRITE_ONLY_TABLE",
					Title:    fmt.Sprintf("Table %s has %d writer(s) and 0 static readers", name, tbl.Writers),
					Detail:   "Verify whether reads occur through custom SQL views or external analytics.",
					Targets:  []string{tbl.ID},
				})
			}
		}

		score += 3*min(tbl.Writers, 10) + min(tbl.Readers, 10)
		if score > 100 {
			score = 100
		}
		tbl.Heat = score
	}

	for _, grp := range cyclicGroups {
		targets := make([]string, 0, len(grp))
		for _, name := range grp {
			targets = append(targets, "t:"+name)
		}
		findings = append(findings, AnatomyFinding{
			Severity: "MEDIUM",
			Code:     "DEFERRABLE_CYCLIC_FK",
			Title:    fmt.Sprintf("Cyclic FK group (%s)", strings.Join(grp, " <-> ")),
			Detail:   "Deferrable foreign keys in this cycle are checked at COMMIT rather than on Put.",
			Targets:  targets,
		})
	}

	// Dead internal topics (internal topic with 0 consumers/projections/flows)
	consumedTopics := map[string]bool{}
	for _, ed := range edges {
		if ed.Kind == "consume" || ed.Kind == "project" || ed.Kind == "flow_event" {
			consumedTopics[strings.TrimPrefix(ed.From, "e:")] = true
		}
	}
	for _, topic := range slices.Sorted(maps.Keys(topicSet)) {
		if topicSet[topic] && !consumedTopics[topic] {
			findings = append(findings, AnatomyFinding{
				Severity: "INFO",
				Code:     "DEAD_INTERNAL_TOPIC",
				Title:    fmt.Sprintf("Internal topic %s has no local consumer or projection", topic),
				Detail:   "Declared with publish[topic] = null and no local consumer, projection, or event flow.",
				Targets:  []string{"e:" + topic},
			})
		}
	}

	sortAnatomyFindings(findings)
	return findings
}

func sortAnatomyFindings(findings []AnatomyFinding) {
	sevRank := map[string]int{"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2, "INFO": 3}
	slices.SortStableFunc(findings, func(a, b AnatomyFinding) int {
		if sevRank[a.Severity] != sevRank[b.Severity] {
			return sevRank[a.Severity] - sevRank[b.Severity]
		}
		if a.Code != b.Code {
			return strings.Compare(a.Code, b.Code)
		}
		return strings.Compare(a.Title, b.Title)
	})
}

func findCascadeGuardedChild(start string, adj map[string][]string, tableMap map[string]*AnatomyTable) string {
	visited := map[string]bool{start: true}
	queue := append([]string(nil), adj[start]...)
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if t := tableMap[cur]; t != nil && (len(t.Guarded) > 0 || t.Hazards.Guard > 0) {
			return cur
		}
		queue = append(queue, adj[cur]...)
	}
	return ""
}

func tarjanSCC(adj map[string][]string) [][]string {
	index := 0
	indices := map[string]int{}
	lowlink := map[string]int{}
	onStack := map[string]bool{}
	var stack []string
	var cycles [][]string

	var strongConnect func(v string)
	strongConnect = func(v string) {
		index++
		indices[v] = index
		lowlink[v] = index
		stack = append(stack, v)
		onStack[v] = true

		neighbors := slices.Clone(adj[v])
		slices.Sort(neighbors)
		for _, w := range neighbors {
			if indices[w] == 0 {
				strongConnect(w)
				if lowlink[w] < lowlink[v] {
					lowlink[v] = lowlink[w]
				}
			} else if onStack[w] && indices[w] < lowlink[v] {
				lowlink[v] = indices[w]
			}
		}

		if lowlink[v] == indices[v] {
			var comp []string
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				comp = append(comp, w)
				if w == v {
					break
				}
			}
			if len(comp) >= 2 {
				slices.Sort(comp)
				cycles = append(cycles, comp)
			}
		}
	}

	for _, v := range slices.Sorted(maps.Keys(adj)) {
		if indices[v] == 0 {
			strongConnect(v)
		}
	}
	slices.SortFunc(cycles, func(a, b []string) int { return strings.Compare(a[0], b[0]) })
	return cycles
}

func indexOpenAPIOperations(doc openAPIDocument) map[string]AnatomyEndpoint {
	out := map[string]AnatomyEndpoint{}
	for _, routePath := range slices.Sorted(maps.Keys(doc.Paths)) {
		methods := doc.Paths[routePath]
		for _, method := range slices.Sorted(maps.Keys(methods)) {
			op, ok := methods[method].(map[string]any)
			if !ok {
				continue
			}
			opID, _ := op["operationId"].(string)
			if opID == "" {
				continue
			}
			ep := AnatomyEndpoint{
				Method: strings.ToUpper(method),
				Path:   routePath,
				Status: 200,
			}
			if params, ok := op["parameters"].([]map[string]any); ok {
				ep.Params = params
			}
			if rb, ok := op["requestBody"].(map[string]any); ok {
				if content, ok := rb["content"].(map[string]any); ok {
					for _, media := range slices.Sorted(maps.Keys(content)) {
						ep.ReqMedia = media
						if mObj, ok := content[media].(map[string]any); ok {
							ep.Req = mObj["schema"]
						}
						break
					}
				}
			}
			if resps, ok := op["responses"].(map[string]any); ok {
				var errCodes []int
				for _, codeStr := range slices.Sorted(maps.Keys(resps)) {
					var code int
					if _, scanErr := fmt.Sscanf(codeStr, "%d", &code); scanErr != nil {
						continue
					}
					if code >= 200 && code < 300 {
						ep.Status = code
						if rObj, ok := resps[codeStr].(map[string]any); ok {
							if content, ok := rObj["content"].(map[string]any); ok {
								for _, media := range slices.Sorted(maps.Keys(content)) {
									ep.RespMedia = media
									if mObj, ok := content[media].(map[string]any); ok {
										ep.Res = mObj["schema"]
									}
									break
								}
							}
						}
					} else if code >= 400 {
						errCodes = append(errCodes, code)
					}
				}
				slices.Sort(errCodes)
				ep.Errors = errCodes
			}
			out[opID] = ep
		}
	}
	return out
}

func extractFeatureEndpoints(name string, feat *anatomyManifest, opByID map[string]AnatomyEndpoint) []AnatomyEndpoint {
	var eps []AnatomyEndpoint
	addByID := func(id, role string) {
		if ep, ok := opByID[id]; ok {
			ep.Role = role
			eps = append(eps, ep)
		}
	}
	switch feat.Kind {
	case "http", "saga":
		addByID(name, "")
		addByID(name+"-status", "tracked-status")
	case "flow":
		addByID(name+"-submit", "submit")
		addByID(name+"-status", "status")
		addByID(name+"-apply", "apply")
		addByID(name+"-discard", "discard")
	}
	return eps
}

func collectInvariants(f *anatomyManifest) []string {
	var inv []string
	if f.ReadOnly != nil && *f.ReadOnly {
		inv = append(inv, "readonly")
	}
	if f.Isolation != "" {
		inv = append(inv, f.Isolation)
	}
	if f.Idempotent {
		inv = append(inv, "idempotent")
	}
	if hasJSONValue(f.Cache) {
		inv = append(inv, "cached")
	}
	if strings.TrimSpace(f.Audit.Action) != "" {
		inv = append(inv, "audited")
	}
	if f.Tracked != nil {
		inv = append(inv, "tracked")
	}
	if f.Replay != nil {
		inv = append(inv, "replay")
	}
	if f.RegionSw {
		inv = append(inv, "regionSwitch")
	}
	if f.Request != nil && (f.Request.Format == "multipart" || f.Request.Format == "raw") {
		inv = append(inv, f.Request.Format)
	}
	if f.Response != nil && f.Response.Format == "file" {
		inv = append(inv, "fileResp")
	}
	if f.RequireMFA && !slices.Contains(inv, "mfa") {
		inv = append(inv, "mfa")
	}
	return inv
}

func readServiceProtocol(root, name string) string {
	path := filepath.Join(root, "services", name, "service.json")
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return "http"
	}
	var cfg struct {
		Protocol string `json:"protocol"`
	}
	if json.Unmarshal(raw, &cfg) == nil && cfg.Protocol != "" {
		return cfg.Protocol
	}
	return "http"
}

func inferDomain(name string) string {
	head, _, _ := strings.Cut(strings.ReplaceAll(name, "-", "_"), "_")
	if head == "" {
		return "core"
	}
	return head
}

func inferFeatureDomain(name, primaryTable string, eps []AnatomyEndpoint) string {
	if primaryTable != "" {
		return inferDomain(primaryTable)
	}
	if len(eps) > 0 {
		for _, seg := range strings.Split(eps[0].Path, "/") {
			if seg == "" || seg == "api" || strings.HasPrefix(seg, "v") && len(seg) == 2 || strings.HasPrefix(seg, "{") || seg == "brands" || seg == "cities" {
				continue
			}
			return inferDomain(seg)
		}
	}
	return inferDomain(name)
}

func maskFromOps(ops []string) tableOpMask {
	var m tableOpMask
	for _, op := range ops {
		switch op {
		case "read":
			m |= opRead
		case "write_insert":
			m |= opWriteInsert
		case "write_upsert":
			m |= opWriteUpsert
		case "write_cas":
			m |= opWriteCAS
		case "lock":
			m |= opLock
		case "replace":
			m |= opReplace
		case "delete":
			m |= opDelete
		case "guard":
			m |= opGuard
		}
	}
	return m
}

func shortFingerprint(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:6])
}
