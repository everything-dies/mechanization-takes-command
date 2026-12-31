package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/everything-dies/mechanization-takes-command/internal/journey"
	"github.com/everything-dies/mechanization-takes-command/internal/migrations"
	pgquery "github.com/pganalyze/pg_query_go/v6"
)

//go:embed anatomy_ui.html
var anatomyUIHTML []byte

// AnatomyModel is the architecture inventory consumed by the anatomy UI.
type AnatomyModel struct {
	Journeys      []journey.Journey        `json:"journeys,omitempty"`
	JourneyReport *journey.Report          `json:"journeyReport,omitempty"`
	Version       int                      `json:"v"`
	Service       string                   `json:"service"`
	RepoURL       string                   `json:"repoUrl,omitempty"`
	Fingerprint   string                   `json:"fingerprint"`
	Audit         AuditReport              `json:"audit"`
	Tables        []AnatomyTable           `json:"tables"`
	Features      []AnatomyFeature         `json:"features"`
	Edges         []AnatomyEdge            `json:"edges"`
	Sinks         []AnatomySink            `json:"sinks,omitempty"`
	Services      []AnatomyExternalService `json:"services,omitempty"`
	Topics        []AnatomyTopic           `json:"topics,omitempty"`
	Findings      []AnatomyFinding         `json:"findings,omitempty"`
	SampleTraces  []AnatomySampleTrace     `json:"sampleTraces,omitempty"`
	Schemas       map[string]any           `json:"schemas,omitempty"`
}

type AnatomySampleTrace struct {
	Label   string          `json:"label"`
	Summary string          `json:"summary,omitempty"`
	OTLP    json.RawMessage `json:"otlp"`
}

type AnatomyTable struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	File        string          `json:"file,omitempty"`
	Line        int             `json:"line,omitempty"`
	Handle      string          `json:"handle"`
	Domain      string          `json:"domain"`
	Kind        string          `json:"kind"`
	Scope       string          `json:"scope"`
	RLS         bool            `json:"rls"`
	PostGIS     bool            `json:"postgis"`
	PK          []string        `json:"pk"`
	Guarded     []string        `json:"guarded"`
	Heat        int             `json:"heat"`
	Readers     int             `json:"readers"`
	Writers     int             `json:"writers"`
	Hazards     AnatomyHazards  `json:"hazards"`
	CyclicFK    bool            `json:"cyclicFK"`
	Fingerprint string          `json:"fingerprint"`
	Columns     []AnatomyColumn `json:"columns"`
	FKs         []AnatomyFK     `json:"fks"`
	Indexes     []AnatomyIndex  `json:"indexes"`
}

type AnatomyHazards struct {
	Serializable int `json:"serializable"`
	Lock         int `json:"lock"`
	Replace      int `json:"replace"`
	Claim        int `json:"claim"`
	Fanout       int `json:"fanout"`
	Guard        int `json:"guard"`
	OutsideTx    int `json:"outsideTx"`
	OCC          int `json:"occ"`
	Upsert       int `json:"upsert"`
}

type AnatomyColumn struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	NotNull bool   `json:"notNull"`
	PK      bool   `json:"pk"`
	FK      string `json:"fk"`
	Default string `json:"default"`
	Guarded bool   `json:"guarded"`
	Spatial bool   `json:"spatial"`
	SRID    int    `json:"srid"`
}

type AnatomyFK struct {
	Cols       []string `json:"cols"`
	To         string   `json:"to"`
	ToCols     []string `json:"toCols"`
	OnDelete   string   `json:"onDelete"`
	Deferrable bool     `json:"deferrable"`
	Indexed    bool     `json:"indexed"`
	Cyclic     bool     `json:"cyclic"`
}

type AnatomyIndex struct {
	Name    string   `json:"name"`
	Cols    []string `json:"cols"`
	Method  string   `json:"method"`
	Unique  bool     `json:"unique"`
	Partial bool     `json:"partial"`
}

type AnatomyFeature struct {
	Journeys      []string          `json:"journeys,omitempty"`
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Domain        string            `json:"domain"`
	Kind          string            `json:"kind"`
	Work          string            `json:"work"`
	Scope         string            `json:"scope"`
	Auth          string            `json:"auth"`
	RequireMFA    bool              `json:"requireMFA,omitempty"`
	MaxAuthAge    string            `json:"maxAuthAge,omitempty"`
	Roles         []string          `json:"roles"`
	Permission    string            `json:"permission"`
	Isolation     string            `json:"isolation"`
	Retries       int               `json:"retries"`
	Invariants    []string          `json:"invariants"`
	Calls         []string          `json:"calls"`
	Publish       []string          `json:"publish"`
	Topic         string            `json:"topic"`
	Guard         *AnatomyGuard     `json:"guard"`
	SagaSteps     []string          `json:"sagaSteps"`
	AuditAction   string            `json:"auditAction"`
	AuthorizeNoop bool              `json:"authorizeNoop"`
	File          string            `json:"file"`
	Fingerprint   string            `json:"fingerprint"`
	Endpoints     []AnatomyEndpoint `json:"endpoints"`
}

type AnatomyGuard struct {
	Row          string   `json:"row"`
	Columns      []string `json:"columns"`
	MaxAge       string   `json:"maxAge"`
	ReviewMaxAge string   `json:"reviewMaxAge"`
}

type AnatomyEndpoint struct {
	Method    string           `json:"method"`
	Path      string           `json:"path"`
	Role      string           `json:"role"`
	Status    int              `json:"status"`
	Params    []map[string]any `json:"params"`
	ReqMedia  string           `json:"reqMedia"`
	Req       any              `json:"req"`
	RespMedia string           `json:"respMedia"`
	Res       any              `json:"res"`
	Errors    []int            `json:"errors"`
}

type AnatomyEdge struct {
	From        string   `json:"from"`
	To          string   `json:"to"`
	Kind        string   `json:"kind"`
	Ops         []string `json:"ops"`
	Via         []string `json:"via"`
	File        string   `json:"file"`
	Fingerprint string   `json:"fingerprint"`
}

type AnatomySink struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Type   string `json:"type"`
	Handle string `json:"handle"`
}

type AnatomyExternalService struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
}

type AnatomyTopic struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Internal bool   `json:"internal"`
}

type AnatomyFinding struct {
	Category string   `json:"category,omitempty"`
	Feature  string   `json:"feature,omitempty"`
	Severity string   `json:"severity"`
	Code     string   `json:"code"`
	Title    string   `json:"title"`
	Detail   string   `json:"detail"`
	Targets  []string `json:"targets"`
}

func writeAnatomyHTML(w io.Writer, model AnatomyModel) error {
	raw, err := json.Marshal(model)
	if err != nil {
		return err
	}
	_, err = w.Write(bytes.Replace(anatomyUIHTML, []byte("__MTC_ANATOMY_JSON__"), raw, 1))
	return err
}

func writeAnatomyJSON(w io.Writer, model AnatomyModel) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(model)
}

// anatomySchema loads the combined migration catalog when the service has migrations.
func anatomySchema(root string) (map[string]*tableDefinition, []string, error) {
	storeDir := filepath.Join(root, "store")
	storeRoot, err := os.OpenRoot(storeDir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]*tableDefinition{}, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = storeRoot.Close() }()
	if _, statErr := storeRoot.Stat("migrations"); errors.Is(statErr, os.ErrNotExist) {
		return map[string]*tableDefinition{}, nil, nil
	} else if statErr != nil {
		return nil, nil, statErr
	}
	core, err := migrationSQL(migrations.Files, "*.sql")
	if err != nil {
		return nil, nil, err
	}
	sql, err := migrationSQL(storeRoot.FS(), "migrations/*.sql")
	if err != nil {
		return nil, nil, err
	}
	shared, err := readSharedTables(storeDir)
	if err != nil {
		return nil, nil, err
	}
	tables, err := tableSchema(core + sql)
	return tables, shared, err
}

type tableSourceLoc struct {
	File string
	Line int
}

func anatomyTableSources(root string) map[string]tableSourceLoc {
	sources := map[string]tableSourceLoc{}
	store, err := os.OpenRoot(filepath.Join(root, "store"))
	if err != nil {
		return sources
	}
	defer func() { _ = store.Close() }()
	names, err := fs.Glob(store.FS(), "migrations/*.sql")
	if err != nil {
		return sources
	}
	for _, name := range names {
		data, readErr := fs.ReadFile(store.FS(), name)
		if readErr != nil {
			continue
		}
		up, _, _ := strings.Cut(string(data), "-- +goose Down")
		parsed, parseErr := pgquery.Parse(up)
		tokens, scanErr := pgquery.Scan(up)
		if parseErr != nil || scanErr != nil {
			continue
		}
		for _, stmt := range parsed.Stmts {
			create := stmt.Stmt.GetCreateStmt()
			if create == nil || create.Relation == nil || (create.Relation.Schemaname != "" && create.Relation.Schemaname != "public") {
				continue
			}
			if _, exists := sources[create.Relation.Relname]; exists {
				continue
			}
			for _, token := range tokens.Tokens {
				if token.Start >= stmt.StmtLocation && token.Token == pgquery.Token_CREATE {
					sources[create.Relation.Relname] = tableSourceLoc{File: "store/" + name, Line: strings.Count(up[:token.Start], "\n") + 1}
					break
				}
			}
		}
	}
	return sources
}
