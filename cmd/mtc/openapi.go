package main

import (
	"encoding/json"
	"fmt"
	"go/types"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

type openAPIManifest struct {
	Kind       string              `json:"kind"`
	Route      string              `json:"route"`
	Roles      []string            `json:"roles"`
	Status     int                 `json:"status"`
	ReadOnly   *bool               `json:"readonly"`
	Work       string              `json:"work"`
	Cache      json.RawMessage     `json:"cache"`
	Isolation  string              `json:"isolation"`
	Idempotent bool                `json:"idempotent"`
	Auth       *AuthSettings       `json:"auth"`
	Allowance  *Allowance          `json:"allowance"`
	Fanout     string              `json:"fanout"`
	Tracked    *Tracked            `json:"tracked"`
	Replay     json.RawMessage     `json:"replay"`
	Steps      []SagaStep          `json:"steps"`
	Tenant     *TenantSource       `json:"tenant"`
	Permission string              `json:"permission"`
	Request    *RequestSettings    `json:"request"`
	Response   *ResponseSettings   `json:"response"`
	Routes     FlowRoutes          `json:"routes"`
	Completion FlowCompletion      `json:"completion"`
	Guard      *Guard              `json:"guard"`
	Review     *FlowReview         `json:"review"`
	Publish    map[string][]string `json:"publish"`
}

type openAPIDocument struct {
	OpenAPI    string                    `json:"openapi"`
	Info       openAPIInfo               `json:"info"`
	Paths      map[string]map[string]any `json:"paths"`
	Components openAPIComponents         `json:"components"`
}

type openAPIInfo struct {
	Title       string `json:"title"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

type openAPIComponents struct {
	SecuritySchemes map[string]any `json:"securitySchemes"`
	Schemas         map[string]any `json:"schemas"`
}

type schemaBuilder struct {
	schemas map[string]any
	seen    map[string]bool
}

func newSchemaBuilder() *schemaBuilder {
	problem := map[string]any{
		"type":     "object",
		"required": []string{"error"},
		"properties": map[string]any{
			"error":          map[string]any{"type": "string"},
			"code":           map[string]any{"type": "string"},
			"field":          map[string]any{"type": "string"},
			"currentVersion": map[string]any{"type": "integer", "format": "int64"},
			"nextAction":     map[string]any{"type": "string"},
		},
	}
	return &schemaBuilder{
		schemas: map[string]any{
			"ErrorResponse": problem,
			"Problem":       problem,
			"TrackedStatus": map[string]any{
				"type":     "object",
				"required": []string{"id", "state", "acceptedAt"},
				"properties": map[string]any{
					"id":         map[string]any{"type": "string"},
					"state":      map[string]any{"type": "string"},
					"acceptedAt": map[string]any{"type": "string", "format": "date-time"},
					"startedAt":  map[string]any{"type": "string", "format": "date-time"},
					"finishedAt": map[string]any{"type": "string", "format": "date-time"},
					"expiresAt":  map[string]any{"type": "string", "format": "date-time"},
					"result":     map[string]any{},
					"error": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"code": map[string]any{"type": "string"},
						},
					},
				},
			},
		},
		seen: map[string]bool{},
	}
}

func (b *schemaBuilder) schemaFor(t types.Type, depth int) map[string]any {
	if t == nil || depth > 8 {
		return map[string]any{}
	}
	if alias, ok := t.(*types.Alias); ok {
		return b.schemaFor(types.Unalias(alias), depth)
	}
	if ptr, ok := t.(*types.Pointer); ok {
		s := b.schemaFor(ptr.Elem(), depth)
		if typ, ok := s["type"].(string); ok {
			cp := maps.Clone(s)
			cp["type"] = []string{typ, "null"}
			return cp
		}
		return s
	}
	if named, ok := t.(*types.Named); ok {
		obj := named.Obj()
		pkgPath := ""
		if obj.Pkg() != nil {
			pkgPath = obj.Pkg().Path()
		}
		full := pkgPath + "." + obj.Name()
		switch full {
		case "time.Time":
			return map[string]any{"type": "string", "format": "date-time"}
		case "encoding/json.RawMessage":
			return map[string]any{}
		case "github.com/everything-dies/mechanization-takes-command/platform.Area":
			return map[string]any{"type": "object", "description": "GeoJSON Polygon or MultiPolygon"}
		case "github.com/jackc/pgx/v5/pgtype.Timestamptz", "github.com/jackc/pgx/v5/pgtype.Timestamp":
			return map[string]any{"type": []string{"string", "null"}, "format": "date-time"}
		case "github.com/jackc/pgx/v5/pgtype.Date":
			return map[string]any{"type": []string{"string", "null"}, "format": "date"}
		case "github.com/jackc/pgx/v5/pgtype.Text":
			return map[string]any{"type": []string{"string", "null"}}
		case "github.com/jackc/pgx/v5/pgtype.Int4", "github.com/jackc/pgx/v5/pgtype.Int8":
			return map[string]any{"type": []string{"integer", "null"}}
		case "github.com/jackc/pgx/v5/pgtype.Float8", "github.com/jackc/pgx/v5/pgtype.Numeric":
			return map[string]any{"type": []string{"number", "null"}}
		case "github.com/jackc/pgx/v5/pgtype.Bool":
			return map[string]any{"type": []string{"boolean", "null"}}
		}
		if _, isStruct := named.Underlying().(*types.Struct); isStruct {
			name := openAPISchemaName(pkgPath, obj.Name())
			if !b.seen[name] {
				b.seen[name] = true
				b.schemas[name] = b.structSchema(named.Underlying().(*types.Struct), depth+1, false)
			}
			return map[string]any{"$ref": "#/components/schemas/" + name}
		}
		return b.schemaFor(named.Underlying(), depth+1)
	}
	switch u := t.(type) {
	case *types.Basic:
		switch u.Kind() {
		case types.Bool:
			return map[string]any{"type": "boolean"}
		case types.Int, types.Int8, types.Int16, types.Int32, types.Uint, types.Uint8, types.Uint16, types.Uint32:
			return map[string]any{"type": "integer", "format": "int32"}
		case types.Int64, types.Uint64:
			return map[string]any{"type": "integer", "format": "int64"}
		case types.Float32, types.Float64:
			return map[string]any{"type": "number"}
		case types.String:
			return map[string]any{"type": "string"}
		default:
			return map[string]any{}
		}
	case *types.Slice:
		if basic, ok := u.Elem().(*types.Basic); ok && basic.Kind() == types.Byte {
			return map[string]any{"type": "string", "format": "byte"}
		}
		return map[string]any{"type": "array", "items": b.schemaFor(u.Elem(), depth+1)}
	case *types.Array:
		return map[string]any{"type": "array", "items": b.schemaFor(u.Elem(), depth+1)}
	case *types.Map:
		return map[string]any{"type": "object", "additionalProperties": b.schemaFor(u.Elem(), depth+1)}
	case *types.Struct:
		return b.structSchema(u, depth+1, false)
	default:
		return map[string]any{}
	}
}

func (b *schemaBuilder) structSchema(st *types.Struct, depth int, bodyOnly bool) map[string]any {
	props := map[string]any{}
	var required []string
	b.collectStructFields(st, depth, bodyOnly, props, &required)
	out := map[string]any{
		"type":       "object",
		"properties": props,
	}
	if len(required) > 0 {
		slices.Sort(required)
		out["required"] = slices.Compact(required)
	}
	return out
}

func (b *schemaBuilder) collectStructFields(st *types.Struct, depth int, bodyOnly bool, props map[string]any, required *[]string) {
	for i := range st.NumFields() {
		field := st.Field(i)
		if !field.Exported() {
			continue
		}
		tag := reflect.StructTag(st.Tag(i))
		if bodyOnly && (tag.Get("path") != "" || tag.Get("query") != "") {
			continue
		}
		jsonTag := tag.Get("json")
		if jsonTag == "-" {
			continue
		}
		if field.Embedded() && jsonTag == "" {
			ft := types.Unalias(field.Type())
			if ptr, ok := ft.(*types.Pointer); ok {
				ft = types.Unalias(ptr.Elem())
			}
			if embedded, ok := ft.Underlying().(*types.Struct); ok {
				b.collectStructFields(embedded, depth, bodyOnly, props, required)
				continue
			}
		}
		name, opts, _ := strings.Cut(jsonTag, ",")
		if name == "" {
			name = field.Name()
		}
		props[name] = b.schemaFor(field.Type(), depth+1)
		if !strings.Contains(opts, "omitempty") {
			if _, isPtr := field.Type().(*types.Pointer); !isPtr {
				*required = append(*required, name)
			}
		}
	}
}

func (b *schemaBuilder) extractInputParams(t types.Type) ([]map[string]any, map[string]any) {
	if t == nil {
		return nil, nil
	}
	ft := types.Unalias(t)
	st, ok := ft.Underlying().(*types.Struct)
	if !ok {
		return nil, b.schemaFor(t, 0)
	}
	var params []map[string]any
	seen := map[string]bool{}
	var walk func(s *types.Struct)
	walk = func(s *types.Struct) {
		for i := range s.NumFields() {
			field := s.Field(i)
			if !field.Exported() {
				continue
			}
			tag := reflect.StructTag(s.Tag(i))
			if field.Embedded() && tag.Get("json") == "" && tag.Get("path") == "" && tag.Get("query") == "" {
				et := types.Unalias(field.Type())
				if ptr, ok := et.(*types.Pointer); ok {
					et = types.Unalias(ptr.Elem())
				}
				if emb, ok := et.Underlying().(*types.Struct); ok {
					walk(emb)
					continue
				}
			}
			if p := tag.Get("path"); p != "" && !seen["path:"+p] {
				seen["path:"+p] = true
				params = append(params, map[string]any{
					"name":     p,
					"in":       "path",
					"required": true,
					"schema":   b.schemaFor(field.Type(), 0),
				})
			}
			if q := tag.Get("query"); q != "" && !seen["query:"+q] {
				seen["query:"+q] = true
				params = append(params, map[string]any{
					"name":     q,
					"in":       "query",
					"required": false,
					"schema":   b.schemaFor(field.Type(), 0),
				})
			}
		}
	}
	walk(st)

	bodySchema := b.structSchema(st, 0, true)
	props, _ := bodySchema["properties"].(map[string]any)
	if len(props) == 0 {
		return params, nil
	}
	return params, bodySchema
}

var pathParamRE = regexp.MustCompile(`\{([^}]+)\}`)

func ensureRoutePathParams(routePath string, params []map[string]any) []map[string]any {
	existing := map[string]bool{}
	for _, p := range params {
		if in, _ := p["in"].(string); in == "path" {
			if name, _ := p["name"].(string); name != "" {
				existing[name] = true
			}
		}
	}
	for _, match := range pathParamRE.FindAllStringSubmatch(routePath, -1) {
		name := match[1]
		if !existing[name] {
			existing[name] = true
			params = append(params, map[string]any{
				"name":     name,
				"in":       "path",
				"required": true,
				"schema":   map[string]any{"type": "string"},
			})
		}
	}
	slices.SortFunc(params, func(a, b map[string]any) int {
		ia, _ := a["in"].(string)
		ib, _ := b["in"].(string)
		if ia != ib {
			return strings.Compare(ia, ib)
		}
		na, _ := a["name"].(string)
		nb, _ := b["name"].(string)
		return strings.Compare(na, nb)
	})
	return params
}

func openAPISchemaName(pkgPath, typeName string) string {
	seg := pkgPath
	if idx := strings.LastIndex(seg, "/"); idx >= 0 {
		seg = seg[idx+1:]
	}
	var b strings.Builder
	for _, part := range strings.FieldsFunc(seg+"_"+typeName, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9')
	}) {
		if len(part) == 0 {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	return b.String()
}

func splitRoute(route string) (string, string, bool) {
	method, path, ok := strings.Cut(strings.TrimSpace(route), " ")
	if !ok || method == "" || path == "" {
		return "", "", false
	}
	return strings.ToLower(method), strings.TrimSpace(path), true
}

func loadFeaturePackages(root, featuresDir string) map[string]*packages.Package {
	byDir, _ := loadWorkspacePackages(root, featuresDir, packages.NeedName|packages.NeedFiles|packages.NeedTypes, false)
	return byDir
}

func loadWorkspacePackages(root, featuresDir string, mode packages.LoadMode, includeLib bool) (map[string]*packages.Package, []*packages.Package) {
	absFeatures, err := filepath.Abs(featuresDir)
	if err != nil {
		return nil, nil
	}
	cfg := &packages.Config{
		Mode: mode,
		Dir:  root,
		Env:  append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local"),
	}
	rel, err := filepath.Rel(root, absFeatures)
	if err != nil {
		rel = featuresDir
	}
	pattern := "./" + filepath.ToSlash(filepath.Clean(rel)) + "/..."
	patterns := []string{pattern}
	if includeLib {
		if info, statErr := os.Stat(filepath.Join(root, "lib")); statErr == nil && info.IsDir() {
			patterns = append(patterns, "./lib/...")
		}
	}
	pkgs, err := packages.Load(cfg, patterns...)
	if err != nil {
		return nil, nil
	}
	byDir := map[string]*packages.Package{}
	for _, pkg := range pkgs {
		if len(pkg.GoFiles) == 0 || pkg.Types == nil {
			continue
		}
		byDir[filepath.Clean(filepath.Dir(pkg.GoFiles[0]))] = pkg
	}
	return byDir, pkgs
}

func lookupType(pkg *packages.Package, name string) types.Type {
	if pkg == nil || pkg.Types == nil {
		return nil
	}
	obj := pkg.Types.Scope().Lookup(name)
	if obj == nil {
		return nil
	}
	return obj.Type()
}

func generateOpenAPI(root, featuresDir string) (openAPIDocument, error) {
	return generateOpenAPIWithPackages(root, featuresDir, loadFeaturePackages(root, featuresDir))
}

func generateOpenAPIWithPackages(root, featuresDir string, pkgByDir map[string]*packages.Package) (openAPIDocument, error) {
	modulePath, _, err := consumer(root)
	if err != nil {
		modulePath = filepath.Base(root)
	}
	entries, err := os.ReadDir(featuresDir)
	if err != nil {
		return openAPIDocument{}, err
	}
	builder := newSchemaBuilder()
	paths := map[string]map[string]any{}
	addOp := func(route string, op map[string]any) {
		method, routePath, ok := splitRoute(route)
		if !ok {
			return
		}
		if paths[routePath] == nil {
			paths[routePath] = map[string]any{}
		}
		paths[routePath][method] = op
	}

	routeCount := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		featDir := filepath.Join(featuresDir, entry.Name())
		manifestPath := filepath.Join(featDir, "feature.json")
		raw, readErr := os.ReadFile(filepath.Clean(manifestPath))
		if os.IsNotExist(readErr) {
			continue
		}
		if readErr != nil {
			return openAPIDocument{}, readErr
		}
		var feat openAPIManifest
		if unmarshalErr := json.Unmarshal(raw, &feat); unmarshalErr != nil {
			return openAPIDocument{}, fmt.Errorf("%s: %w", manifestPath, unmarshalErr)
		}
		if feat.Kind == "" {
			feat.Kind = "http"
		}
		if feat.Kind == "http" && feat.Work == "" {
			feat.Work = "steps"
		}

		absFeatDir, _ := filepath.Abs(featDir)
		pkg := pkgByDir[filepath.Clean(absFeatDir)]
		inputType := lookupType(pkg, "Input")
		outputType := lookupType(pkg, "Output")

		sec := []map[string][]string{{"bearerAuth": {}}}
		if feat.Auth != nil && feat.Auth.kind() == "hmac" {
			sec = []map[string][]string{{"partnerHmac": {}}}
		}

		switch feat.Kind {
		case "http", "saga":
			method, routePath, ok := splitRoute(feat.Route)
			if !ok {
				continue
			}
			params, bodySchema := builder.extractInputParams(inputType)
			params = ensureRoutePathParams(routePath, params)
			if feat.Work == "apply" {
				params = append(params, map[string]any{
					"name":        "If-Match",
					"in":          "header",
					"required":    true,
					"description": "Optimistic concurrency version from prior ETag",
					"schema":      map[string]any{"type": "string"},
				})
			}
			if feat.Idempotent {
				params = append(params, map[string]any{
					"name":        "Idempotency-Key",
					"in":          "header",
					"required":    true,
					"description": "Client-generated idempotency key",
					"schema":      map[string]any{"type": "string"},
				})
			}

			status := feat.Status
			if status == 0 {
				if feat.Work == "process" {
					status = 202
				} else {
					status = 200
				}
			}

			responses := standardErrorResponses(feat.Work == "apply", feat.Allowance != nil)
			okResp := map[string]any{"description": "Success"}
			switch {
			case feat.Tracked != nil:
				okResp["headers"] = map[string]any{
					"Location": map[string]any{"description": "Status polling URL", "schema": map[string]any{"type": "string"}},
				}
				okResp["content"] = map[string]any{
					"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TrackedStatus"}},
				}
			case feat.Response != nil && feat.Response.Format == "file":
				okResp["content"] = map[string]any{
					"application/octet-stream": map[string]any{"schema": map[string]any{"type": "string", "format": "binary"}},
				}
			case outputType != nil:
				okResp["content"] = map[string]any{
					"application/json": map[string]any{"schema": builder.schemaFor(outputType, 0)},
				}
			}
			responses[strconv.Itoa(status)] = okResp

			op := map[string]any{
				"operationId": entry.Name(),
				"tags":        []string{feat.Kind},
				"security":    sec,
				"responses":   responses,
				"x-mtc-kind":  feat.Kind,
			}
			if feat.Kind == "http" {
				op["x-mtc-work"] = feat.Work
			}
			if feat.Tenant != nil && feat.Tenant.From != "" {
				op["x-mtc-tenant"] = feat.Tenant.From
			}
			if feat.Isolation != "" {
				op["x-mtc-isolation"] = feat.Isolation
			}
			if feat.Fanout != "" {
				op["x-mtc-fanout"] = feat.Fanout
			}
			if hasJSONValue(feat.Cache) {
				op["x-mtc-cached"] = true
			}
			if len(params) > 0 {
				op["parameters"] = params
			}
			if method == "post" || method == "put" || method == "patch" || method == "delete" {
				switch {
				case feat.Request != nil && feat.Request.Format == "multipart":
					fileField := feat.Request.FileField
					if fileField == "" {
						fileField = "file"
					}
					op["requestBody"] = map[string]any{
						"required": true,
						"content": map[string]any{
							"multipart/form-data": map[string]any{
								"schema": map[string]any{
									"type": "object",
									"properties": map[string]any{
										fileField: map[string]any{"type": "string", "format": "binary"},
									},
									"required": []string{fileField},
								},
							},
						},
					}
				case feat.Request != nil && feat.Request.Format == "raw":
					op["requestBody"] = map[string]any{
						"required": true,
						"content": map[string]any{
							"application/octet-stream": map[string]any{
								"schema": map[string]any{"type": "string", "format": "binary"},
							},
						},
					}
				case bodySchema != nil:
					op["requestBody"] = map[string]any{
						"required": method != "delete",
						"content": map[string]any{
							"application/json": map[string]any{"schema": bodySchema},
						},
					}
				}
			}
			addOp(feat.Route, op)
			routeCount++

			if feat.Tracked != nil && feat.Tracked.Route != "" {
				_, statusPath, ok := splitRoute(feat.Tracked.Route)
				if ok {
					statusOp := map[string]any{
						"operationId": entry.Name() + "-status",
						"tags":        []string{"tracked"},
						"security":    sec,
						"parameters":  ensureRoutePathParams(statusPath, nil),
						"responses": map[string]any{
							"200": map[string]any{
								"description": "Tracked operation status",
								"content": map[string]any{
									"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TrackedStatus"}},
								},
							},
							"404": errorRefResponse("Operation not found"),
						},
						"x-mtc-kind": "tracked-status",
					}
					addOp(feat.Tracked.Route, statusOp)
					routeCount++
				}
			}

		case "flow":
			if feat.Routes.Submit != "" {
				_, submitPath, ok := splitRoute(feat.Routes.Submit)
				if ok {
					params, bodySchema := builder.extractInputParams(inputType)
					params = ensureRoutePathParams(submitPath, params)
					op := map[string]any{
						"operationId": entry.Name() + "-submit",
						"tags":        []string{"flow"},
						"security":    sec,
						"parameters":  params,
						"responses": map[string]any{
							"202": map[string]any{
								"description": "Flow accepted",
								"content": map[string]any{
									"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TrackedStatus"}},
								},
							},
							"400": errorRefResponse("Invalid request"),
							"409": errorRefResponse("Resource guarded by an open flow"),
						},
						"x-mtc-kind": "flow",
					}
					if feat.Guard != nil && feat.Guard.Row != "" {
						op["x-mtc-guard-table"] = feat.Guard.Row
					}
					if bodySchema != nil {
						op["requestBody"] = map[string]any{
							"required": true,
							"content": map[string]any{
								"application/json": map[string]any{"schema": bodySchema},
							},
						}
					}
					addOp(feat.Routes.Submit, op)
					routeCount++
				}
			}
			for _, sub := range []struct {
				suffix string
				route  string
			}{
				{"status", feat.Routes.Status},
				{"apply", feat.Routes.Apply},
				{"discard", feat.Routes.Discard},
			} {
				if sub.route == "" {
					continue
				}
				_, subPath, ok := splitRoute(sub.route)
				if !ok {
					continue
				}
				addOp(sub.route, map[string]any{
					"operationId": entry.Name() + "-" + sub.suffix,
					"tags":        []string{"flow"},
					"security":    sec,
					"parameters":  ensureRoutePathParams(subPath, nil),
					"responses": map[string]any{
						"200": map[string]any{
							"description": "Flow " + sub.suffix,
							"content": map[string]any{
								"application/json": map[string]any{"schema": map[string]any{"$ref": "#/components/schemas/TrackedStatus"}},
							},
						},
						"404": errorRefResponse("Flow not found"),
						"409": errorRefResponse("Invalid flow state transition"),
					},
					"x-mtc-kind": "flow-" + sub.suffix,
				})
				routeCount++
			}
		}
	}

	return openAPIDocument{
		OpenAPI: "3.1.0",
		Info: openAPIInfo{
			Title:       modulePath,
			Version:     "generated",
			Description: fmt.Sprintf("Generated directly from feature.json manifests and Go contract types by go tool mtc -openapi (%d routes, %d component schemas).", routeCount, len(builder.schemas)),
		},
		Paths: paths,
		Components: openAPIComponents{
			SecuritySchemes: map[string]any{
				"bearerAuth":  map[string]any{"type": "http", "scheme": "bearer", "bearerFormat": "JWT"},
				"partnerHmac": map[string]any{"type": "apiKey", "in": "header", "name": "Signature"},
			},
			Schemas: builder.schemas,
		},
	}, nil
}

func standardErrorResponses(hasIfMatch, hasRateLimit bool) map[string]any {
	res := map[string]any{
		"400": errorRefResponse("Validation or JSON decode error"),
		"401": errorRefResponse("Missing or invalid credentials"),
		"403": errorRefResponse("Forbidden"),
		"404": errorRefResponse("Not found (or outside caller tenant)"),
		"409": errorRefResponse("Version conflict or guarded resource"),
		"422": errorRefResponse("Unprocessable entity"),
		"500": errorRefResponse("Internal error"),
		"503": errorRefResponse("Downstream unavailable"),
	}
	if hasIfMatch {
		res["412"] = errorRefResponse("Stale If-Match precondition")
		res["428"] = errorRefResponse("Missing If-Match header")
	}
	if hasRateLimit {
		res["429"] = errorRefResponse("Rate limit exceeded")
	}
	return res
}

func errorRefResponse(desc string) map[string]any {
	return map[string]any{
		"description": desc,
		"content": map[string]any{
			"application/json": map[string]any{
				"schema": map[string]any{"$ref": "#/components/schemas/ErrorResponse"},
			},
		},
	}
}

func writeOpenAPI(w io.Writer, doc openAPIDocument) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(doc)
}
