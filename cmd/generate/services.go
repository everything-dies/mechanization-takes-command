package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ogen-go/ogen"
	"github.com/ogen-go/ogen/gen"
	"github.com/ogen-go/ogen/gen/genfs"
	"golang.org/x/tools/go/packages"
)

type serviceConfig struct {
	Protocol string `json:"protocol"`
	Contract string `json:"contract"`
	Auth     struct {
		Audience string `json:"audience"`
	} `json:"auth"`
	Calls      servicePolicy `json:"calls"`
	Repeatable []string      `json:"repeatable"`
}

type servicePolicy struct {
	Attempts int    `json:"attempts"`
	Base     string `json:"base"`
	Max      string `json:"max"`
	Timeout  string `json:"timeout"`
	Failures int    `json:"failures"`
	Cooldown string `json:"cooldown"`
}

type servicePackage struct {
	key        string
	name       string
	field      string
	clientPath string
	clientPkg  *packages.Package
	config     serviceConfig
}

func serviceNames(root string) []string {
	paths, _ := filepath.Glob(filepath.Join(root, "services", "*", "service.json"))
	names := make([]string, 0, len(paths))
	for _, path := range paths {
		names = append(names, filepath.Base(filepath.Dir(path)))
	}
	return names
}

func generateServices(root string) error {
	paths, err := filepath.Glob(filepath.Join(root, "services", "*", "service.json"))
	if err != nil {
		return err
	}
	slices.Sort(paths)
	var services []servicePackage
	for _, path := range paths {
		folder := filepath.Dir(path)
		var config serviceConfig
		serviceRoot, err := os.OpenRoot(folder)
		if err != nil {
			return err
		}
		data, readError := serviceRoot.ReadFile("service.json")
		closeError := serviceRoot.Close()
		if readError != nil {
			return readError
		}
		if closeError != nil {
			return closeError
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if decodeError := decoder.Decode(&config); decodeError != nil {
			return fmt.Errorf("%s: %w", path, decodeError)
		}
		if config.Protocol != "http" || config.Contract == "" {
			return fmt.Errorf("%s: this build accepts http services with a contract", path)
		}
		if config.Calls.Attempts < 1 || config.Calls.Failures < 1 {
			return fmt.Errorf("%s: calls.attempts and calls.failures must be positive", path)
		}
		for _, value := range []string{config.Calls.Base, config.Calls.Max, config.Calls.Timeout, config.Calls.Cooldown} {
			duration, durationError := time.ParseDuration(value)
			if durationError != nil || duration <= 0 {
				return fmt.Errorf("%s: calls value %q must be a positive duration", path, value)
			}
		}
		contract := filepath.Join(folder, filepath.Clean(config.Contract))
		relative, err := filepath.Rel(folder, contract)
		if err != nil || strings.HasPrefix(relative, "..") {
			return fmt.Errorf("%s: contract must stay inside its service folder", path)
		}
		output := filepath.Join(folder, "client")
		if removeError := os.RemoveAll(output); removeError != nil {
			return removeError
		}
		packageName := strings.ReplaceAll(filepath.Base(folder), "-", "")
		options := gen.Options{Generator: gen.GenerateOptions{GoVersion: "1.27.5"}}
		contractData, readError := options.SetLocation(contract, gen.RemoteOptions{})
		if readError != nil {
			return fmt.Errorf("read %s contract: %w", folder, readError)
		}
		spec, parseError := ogen.Parse(contractData)
		if parseError != nil {
			return fmt.Errorf("parse %s contract: %w", folder, parseError)
		}
		generator, generationError := gen.NewGenerator(spec, options)
		if generationError != nil {
			return fmt.Errorf("build %s client: %w", folder, generationError)
		}
		if err := os.MkdirAll(output, 0o750); err != nil {
			return err
		}
		if generationError := generator.WriteSource(genfs.FormattedSource{Root: output}, packageName); generationError != nil {
			return fmt.Errorf("generate %s client: %w", folder, generationError)
		}
		if err := addGeneratedPackageComment(output, packageName); err != nil {
			return err
		}
		loaded, loadError := packages.Load(&packages.Config{Dir: root, Mode: packages.NeedName | packages.NeedTypes}, "./"+filepath.ToSlash(filepath.Join("services", filepath.Base(folder), "client")))
		if loadError != nil || len(loaded) != 1 || len(loaded[0].Errors) != 0 {
			loadErrors := append([]error{loadError}, packageErrors(loaded)...)
			return fmt.Errorf("load generated client %s: %w", folder, errors.Join(loadErrors...))
		}
		name := exportedServiceName(filepath.Base(folder))
		services = append(services, servicePackage{key: filepath.Base(folder), name: name, field: name, clientPath: filepath.ToSlash(filepath.Join("services", filepath.Base(folder), "client")), clientPkg: loaded[0], config: config})
	}
	return writeServiceHandles(root, services)
}

func addGeneratedPackageComment(output, packageName string) error {
	clientRoot, err := os.OpenRoot(output)
	if err != nil {
		return err
	}
	file, err := clientRoot.ReadFile("oas_interfaces_gen.go")
	if err != nil {
		return errors.Join(err, clientRoot.Close())
	}
	comment := []byte("// Package " + packageName + " contains the generated HTTP client.\n")
	updated := comment
	updated = append(updated, file...)
	return errors.Join(clientRoot.WriteFile("oas_interfaces_gen.go", updated, 0o600), clientRoot.Close())
}

func packageErrors(loaded []*packages.Package) []error {
	var errs []error
	for _, pkg := range loaded {
		for _, packageError := range pkg.Errors {
			errs = append(errs, errors.New(packageError.Error()))
		}
	}
	return errs
}

func exportedServiceName(name string) string {
	var result strings.Builder
	for _, part := range strings.Split(name, "-") {
		if part != "" {
			result.WriteString(strings.ToUpper(part[:1]))
			result.WriteString(part[1:])
		}
	}
	return result.String()
}

func writeServiceHandles(root string, services []servicePackage) error {
	if err := os.MkdirAll(filepath.Join(root, "factory"), 0o750); err != nil {
		return err
	}
	var source strings.Builder
	source.WriteString(`// Code generated by the service build; DO NOT EDIT.

package factory

import (
	"context"
	"time"
	"github.com/fernandocamargo/contracts-experiment/service-contracts/platform"
`)
	if slices.ContainsFunc(services, func(service servicePackage) bool { return service.config.Auth.Audience != "" }) {
		source.WriteString("\t\"errors\"\n")
	}
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\t%s %q\n", service.clientPkg.Name, "github.com/fernandocamargo/contracts-experiment/service-contracts/"+service.clientPath)
	}
	source.WriteString(")\n\n")
	source.WriteString("// Services contains the typed handles to the outside services.\ntype Services struct {\n\t// Clock supplies the runtime clock.\n\tClock platform.Clock\n\t// Logger writes runtime events.\n\tLogger platform.Logger\n")
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\t// %s is the generated handle for %s.\n\t%s *%s\n", service.field, service.name, service.field, service.name)
	}
	source.WriteString("}\n")
	source.WriteString("\n// WithPolicies returns service handles with the feature's call overrides.\nfunc (services Services) WithPolicies(policies map[string]Policy) Services {\n")
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\tif services.%s != nil { services.%s = services.%s.With%sPolicy(policies[%q]) }\n", service.field, service.field, service.field, service.name, service.key)
	}
	source.WriteString("\treturn services\n}\n")
	for index := range services {
		service := &services[index]
		clientType := service.clientPkg.Types.Scope().Lookup("Client")
		if clientType == nil {
			return fmt.Errorf("%s: generated client has no Client type", service.name)
		}
		fmt.Fprintf(&source, "\n// %s calls the %s service with its generated client.\ntype %s struct { client *%s.Client; breaker *Breaker; policy Policy }\n", service.name, service.name, service.name, service.clientPkg.Name)
		parameters, authSetup := "", ""
		if service.config.Auth.Audience != "" {
			parameters = ", credentials ...platform.Credentials"
			authSetup = fmt.Sprintf("if len(credentials) == 0 || credentials[0] == nil { return nil, errors.New(%q) }; serviceHTTPClient := ServiceHTTPClientForCredentials(credentials[0], %q);\n\t", service.key+" requires credentials", service.config.Auth.Audience)
		}
		fmt.Fprintf(&source, "\n// New%s creates the typed handle for %s.\nfunc New%s(serverURL string%s) (*%s, error) {\n\t%sclient, err := %s.NewClient(serverURL, %s.WithClient(%s))\n\tif err != nil { return nil, err }\n\tpolicy := Policy{Dependency: %q, Attempts: %d, Base: %s, Max: %s, Timeout: %s, Failures: %d, Cooldown: %s}\n\treturn &%s{client: client, breaker: NewBreaker(policy.Failures, policy.Cooldown), policy: policy}, nil\n}\n", service.name, service.name, service.name, parameters, service.name, authSetup, service.clientPkg.Name, service.clientPkg.Name, serviceHTTPClient(service.config.Auth.Audience), service.key, max(service.config.Calls.Attempts, 1), durationLiteral(service.config.Calls.Base), durationLiteral(service.config.Calls.Max), durationLiteral(service.config.Calls.Timeout), max(service.config.Calls.Failures, 1), durationLiteral(service.config.Calls.Cooldown), service.name)
		fmt.Fprintf(&source, "\n// With%sPolicy returns a handle that uses the feature's call policy.\nfunc (handle *%s) With%sPolicy(policy Policy) *%s {\n\tcopy := *handle\n\tpolicy.Dependency = %q\n\tcopy.policy = mergePolicy(handle.policy, policy)\n\treturn &copy\n}\n", service.name, service.name, service.name, service.name, service.key)
		if err := writeServiceMethods(&source, service); err != nil {
			return err
		}
	}
	data, err := format.Source([]byte(source.String()))
	if err != nil {
		return fmt.Errorf("format generated service handles: %w\n%s", err, source.String())
	}
	return os.WriteFile(filepath.Join(root, "factory", "zz_services.go"), data, 0o600)
}

func serviceHTTPClient(audience string) string {
	if audience != "" {
		return "serviceHTTPClient"
	}
	return "ServiceHTTPClient()"
}

func writeServiceMethods(source *strings.Builder, service *servicePackage) error {
	clientType := service.clientPkg.Types.Scope().Lookup("Client").Type()
	methods := types.NewMethodSet(types.NewPointer(clientType))
	known := map[string]bool{}
	for index := 0; index < methods.Len(); index++ {
		method := methods.At(index).Obj()
		if !method.Exported() {
			continue
		}
		signature := method.Type().(*types.Signature)
		if signature.Params().Len() == 0 || signature.Results().Len() != 2 || typeName(signature.Params().At(0).Type()) != "context.Context" || typeName(signature.Results().At(1).Type()) != "error" {
			continue
		}
		operation := method.Name()
		known[operation] = true
		args := signature.Params()
		params := make([]string, args.Len())
		callArgs := make([]string, args.Len())
		for i := 0; i < args.Len(); i++ {
			name := fmt.Sprintf("argument%d", i)
			if i == 0 {
				name = "ctx"
			}
			params[i] = name + " " + types.TypeString(args.At(i).Type(), func(pkg *types.Package) string {
				if pkg.Path() == service.clientPkg.PkgPath {
					return service.clientPkg.Name
				}
				return pkg.Name()
			})
			callArgs[i] = name
		}
		callArgs[0] = "executionContext"
		resultType := signature.Results().At(0).Type()
		resultName := types.TypeString(resultType, func(pkg *types.Package) string {
			if pkg.Path() == service.clientPkg.PkgPath {
				return service.clientPkg.Name
			}
			return pkg.Name()
		})
		fmt.Fprintf(source, "\n// %s calls %s.%s with the generated client.\nfunc (handle *%s) %s(%s) (%s, error) {\n\treturn RunService(ctx, handle.policy, handle.breaker, %t, func(executionContext context.Context) (%s, error) {\n\t\tresult, err := handle.client.%s(%s)\n\t\tif err != nil { return nil, err }\n", operation, service.name, operation, service.name, operation, strings.Join(params, ", "), resultName, slices.Contains(service.config.Repeatable, operation), resultName, operation, strings.Join(callArgs, ", "))
		writeResultMappings(source, service, resultType)
		source.WriteString("\t\treturn result, nil\n\t})\n}\n")
	}
	for _, operation := range service.config.Repeatable {
		if !known[operation] {
			return fmt.Errorf("%s: repeatable names unknown operation %q", service.name, operation)
		}
	}
	return nil
}

func writeResultMappings(source *strings.Builder, service *servicePackage, resultType types.Type) {
	union, ok := resultType.Underlying().(*types.Interface)
	if !ok {
		return
	}
	union.Complete()
	scope := service.clientPkg.Types.Scope()
	var cases []string
	for _, name := range scope.Names() {
		object, ok := scope.Lookup(name).(*types.TypeName)
		if !ok {
			continue
		}
		candidate := types.NewPointer(object.Type())
		if !types.Implements(candidate, union) {
			continue
		}
		status := responseStatus(name)
		if status == 0 {
			continue
		}
		cases = append(cases, fmt.Sprintf("case *%s.%s: return nil, MapServiceStatus(%d)", service.clientPkg.Name, name, status))
	}
	if len(cases) != 0 {
		fmt.Fprintf(source, "\t\tswitch result.(type) { %s }\n", strings.Join(cases, "; "))
	}
}

func responseStatus(name string) int {
	for suffix, status := range map[string]int{"Conflict": 409, "NotFound": 404, "BadRequest": 400, "Unauthorized": 401, "Forbidden": 403, "RequestTimeout": 408, "UnprocessableEntity": 422, "TooManyRequests": 429, "InternalServerError": 500, "BadGateway": 502, "ServiceUnavailable": 503, "GatewayTimeout": 504} {
		if strings.HasSuffix(name, suffix) {
			return status
		}
	}
	return 0
}

func typeName(value types.Type) string {
	return types.TypeString(value, func(pkg *types.Package) string { return pkg.Name() })
}

func durationLiteral(value string) string {
	if _, err := time.ParseDuration(value); err != nil {
		return "0"
	}
	return "time.Duration(" + strconv.FormatInt(int64(mustDuration(value)), 10) + ")"
}

func mustDuration(value string) time.Duration {
	duration, _ := time.ParseDuration(value)
	return duration
}
