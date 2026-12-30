package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/types"
	"maps"
	"os"
	"os/exec"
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
	Protocol  string `json:"protocol"`
	Contract  string `json:"contract"`
	Client    string `json:"client"`
	Interface string `json:"interface"`
	Auth      struct {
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
	protocol   string
	clientPath string
	clientPkg  *packages.Package
	clientType string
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

func generateServices(root, modulePath string) error {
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
		if !slices.Contains([]string{"http", "grpc", "go", "adapter"}, config.Protocol) || (config.Protocol != "adapter" && config.Contract == "") {
			return fmt.Errorf("%s: protocol must be http, grpc, go or adapter, with a contract for non-adapters", path)
		}
		if config.Protocol == "grpc" && config.Auth.Audience == "" {
			return fmt.Errorf("%s: gRPC services must declare an auth audience", path)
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
		if config.Protocol != "go" && config.Protocol != "adapter" {
			if removeError := os.RemoveAll(output); removeError != nil {
				return removeError
			}
		}
		packageName := strings.ReplaceAll(filepath.Base(folder), "-", "")
		clientType := "Client"
		switch config.Protocol {
		case "adapter":
			clientType = config.Interface
			if clientType == "" {
				clientType = "Client"
			}
		case "grpc":
			clientType = exportedServiceName(filepath.Base(folder)) + "Client"
			plugins := `{"version":"v2","plugins":[{"local":["go","tool","protoc-gen-go"],"out":"client","opt":["paths=source_relative"]},{"local":["go","tool","protoc-gen-go-grpc"],"out":"client","opt":["paths=source_relative"]}]}`
			_, dir, moduleError := module(root)
			if moduleError != nil {
				return moduleError
			}
			command := exec.CommandContext(context.Background(), "go", "tool", "-modfile=tools/proto/go.mod", "buf", "generate", "--template", plugins)
			command.Dir = dir
			command.Args = append(command.Args, "--output", folder, folder)
			bufCache, cacheError := os.MkdirTemp("", "service-contracts-buf-")
			if cacheError != nil {
				return cacheError
			}
			command.Env = append(os.Environ(), "BUF_CACHE_DIR="+bufCache)
			if result, commandError := command.CombinedOutput(); commandError != nil {
				return errors.Join(fmt.Errorf("generate %s gRPC client: %w\n%s", folder, commandError, result), os.RemoveAll(bufCache))
			}
			if removeError := os.RemoveAll(bufCache); removeError != nil {
				return removeError
			}
			if commentError := addGeneratedPackageCommentFile(output, filepath.Base(contract[:len(contract)-len(filepath.Ext(contract))])+".pb.go", packageName, "generated gRPC client"); commentError != nil {
				return commentError
			}
		case "go":
			clientType = config.Client
			if clientType == "" {
				return fmt.Errorf("%s: go services must name their client type", path)
			}
			if _, statError := os.Stat(contract); statError != nil {
				return fmt.Errorf("%s: read Go client contract: %w", path, statError)
			}
		default:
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
		}
		clientPath := filepath.ToSlash(filepath.Join("services", filepath.Base(folder), "client"))
		if config.Protocol == "adapter" {
			clientPath = filepath.ToSlash(filepath.Join("services", filepath.Base(folder)))
		}
		loaded, loadError := packages.Load(&packages.Config{Dir: root, Mode: packages.NeedName | packages.NeedTypes}, "./"+clientPath)
		if loadError != nil || len(loaded) != 1 || len(loaded[0].Errors) != 0 {
			loadErrors := append([]error{loadError}, packageErrors(loaded)...)
			return fmt.Errorf("load generated client %s: %w", folder, errors.Join(loadErrors...))
		}
		if config.Protocol == "adapter" {
			obj := loaded[0].Types.Scope().Lookup(clientType)
			if obj == nil {
				return fmt.Errorf("%s: interface %s not found", path, clientType)
			}
			if _, ok := obj.Type().Underlying().(*types.Interface); !ok {
				return fmt.Errorf("%s: %s must be an interface", path, clientType)
			}
		}
		name := exportedServiceName(filepath.Base(folder))
		services = append(services, servicePackage{key: filepath.Base(folder), name: name, field: name, protocol: config.Protocol, clientPath: clientPath, clientPkg: loaded[0], clientType: clientType, config: config})
	}
	return writeServiceHandles(root, modulePath, services)
}

func addGeneratedPackageComment(output, packageName string) error {
	return addGeneratedPackageCommentFile(output, "oas_interfaces_gen.go", packageName, "generated HTTP client")
}

func addGeneratedPackageCommentFile(output, filename, packageName, description string) error {
	clientRoot, err := os.OpenRoot(output)
	if err != nil {
		return err
	}
	file, err := clientRoot.ReadFile(filename)
	if err != nil {
		return errors.Join(err, clientRoot.Close())
	}
	packageLine := bytes.Index(file, []byte("\npackage "))
	if packageLine < 0 {
		return errors.Join(fmt.Errorf("%s has no package clause", filename), clientRoot.Close())
	}
	comment := []byte("// Package " + packageName + " contains the " + description + ".\n")
	updated := append([]byte(nil), file[:packageLine+1]...)
	if !bytes.HasSuffix(updated, []byte("\n\n")) {
		updated = append(updated, '\n')
	}
	updated = append(updated, comment...)
	updated = append(updated, file[packageLine+1:]...)
	return errors.Join(clientRoot.WriteFile(filename, updated, 0o600), clientRoot.Close())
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

func writeServiceHandles(root, modulePath string, services []servicePackage) error {
	if err := os.MkdirAll(filepath.Join(root, "app"), 0o750); err != nil {
		return err
	}
	var source strings.Builder
	source.WriteString(`// Code generated by the service build; DO NOT EDIT.

// Package app connects the application’s typed clients to the runtime.
package app

import (
	"` + coreModule + `/factory"
	"` + coreModule + `/platform"
`)
	if len(services) > 0 {
		source.WriteString("\t\"context\"\n\t\"time\"\n")
	}
	if slices.ContainsFunc(services, func(service servicePackage) bool { return service.protocol == "grpc" }) {
		source.WriteString("\t\"crypto/tls\"\n\t\"google.golang.org/grpc\"\n\t\"google.golang.org/grpc/credentials\"\n")
	}
	hasOutbox := slices.ContainsFunc(services, servicePackage.hasOutboxOperation)
	if hasOutbox || slices.ContainsFunc(services, func(service servicePackage) bool {
		return service.protocol != "adapter" && service.config.Auth.Audience != ""
	}) {
		source.WriteString("\t\"errors\"\n")
	}
	if hasOutbox {
		source.WriteString("\t\"bytes\"\n")
	}
	if slices.ContainsFunc(services, func(service servicePackage) bool { return service.protocol == "http" }) {
		source.WriteString("\t\"fmt\"\n")
	}
	imports := map[string]string{}
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\t%s %q\n", service.clientPkg.Name, modulePath+"/"+service.clientPath)
		if service.protocol != "adapter" {
			continue
		}
		obj := service.clientPkg.Types.Scope().Lookup(service.clientType)
		if obj == nil {
			continue
		}
		methods := types.NewMethodSet(obj.Type())
		for i := 0; i < methods.Len(); i++ {
			types.TypeString(methods.At(i).Obj().Type(), func(pkg *types.Package) string {
				if pkg.Path() != service.clientPkg.PkgPath && pkg.Path() != "context" && pkg.Path() != "time" && pkg.Path() != coreModule+"/factory" && pkg.Path() != coreModule+"/platform" {
					imports[pkg.Path()] = pkg.Name()
				}
				return pkg.Name()
			})
		}
	}
	for _, path := range slices.Sorted(maps.Keys(imports)) {
		fmt.Fprintf(&source, "\t%s %q\n", imports[path], path)
	}
	source.WriteString(")\n\n")
	source.WriteString("// Services contains the typed handles to the outside services.\ntype Services struct {\n\t// Clock supplies the runtime clock.\n\tClock platform.Clock\n\t// Logger writes runtime events.\n\tLogger platform.Logger\n")
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\t// %s is the generated handle for %s.\n\t%s *%s\n", service.field, service.name, service.field, service.name)
	}
	source.WriteString("}\n")
	source.WriteString(`
// Mount registers a feature with the application's shared handles.
type Mount = func(*factory.Runtime, *factory.Service, Services) error

// Build configures the outside services once for all mounted features.
func Build(deps platform.Dependencies, mounts ...Mount) (factory.Service, error) {
	services, err := ConfiguredServices(deps)
	if err != nil { return factory.Service{}, err }
	return factory.BuildWithServices(deps, services, mounts...)
}
`)
	source.WriteString("\n// WithPolicies returns service handles with the feature's call overrides.\nfunc (services Services) WithPolicies(policies map[string]factory.Policy) Services {\n")
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\tif services.%s != nil { services.%s = services.%s.With%sPolicy(policies[%q]) }\n", service.field, service.field, service.field, service.name, service.key)
	}
	source.WriteString("\treturn services\n}\n")
	source.WriteString("\n// Has reports whether a named outside-service handle is configured.\nfunc (services Services) Has(name string) bool { switch name {\n")
	for index := range services {
		fmt.Fprintf(&source, "case %q: return services.%s != nil\n", services[index].key, services[index].field)
	}
	source.WriteString("default: return false } }\n")
	source.WriteString("\n// HTTPSink resolves a configured HTTP recipient by its services folder name.\nfunc (services Services) HTTPSink(name string) (platform.Sink, bool) { switch name {\n")
	for _, service := range services {
		if service.hasOutboxOperation() {
			fmt.Fprintf(&source, "case %q: if services.%s != nil { return services.%s, true }\n", service.key, service.field, service.field)
		}
	}
	source.WriteString("}; return nil, false }\n")
	source.WriteString("\n// ConfiguredServices builds the outside-service handles from deployment endpoints.\nfunc ConfiguredServices(deps platform.Dependencies) (Services, error) {\n\tvar services Services\n")
	for index := range services {
		service := &services[index]
		if service.protocol != "http" {
			continue
		}
		arguments := "endpoint"
		if service.config.Auth.Audience != "" {
			arguments += ", deps.Credentials"
		}
		fmt.Fprintf(&source, "\tif endpoint := deps.Deployment.Services[%q]; endpoint != \"\" { var err error; services.%s, err = New%s(%s); if err != nil { return Services{}, fmt.Errorf(%q, err) } }\n", service.key, service.field, service.name, arguments, "configure "+service.key+": %w")
	}
	source.WriteString("\treturn services, nil\n}\n")
	source.WriteString("\n// WithTransient returns service handles that use the feature's retry rule.\nfunc (services Services) WithTransient(transient factory.Transient) Services {\n")
	for index := range services {
		service := &services[index]
		fmt.Fprintf(&source, "\tif services.%s != nil { copy := *services.%s; copy.ServiceHandle = copy.ServiceHandle.WithTransient(transient); services.%s = &copy }\n", service.field, service.field, service.field)
	}
	source.WriteString("\treturn services\n}\n")
	for index := range services {
		service := &services[index]
		clientType := service.clientPkg.Types.Scope().Lookup(service.clientType)
		if clientType == nil {
			return fmt.Errorf("%s: generated client has no Client type", service.name)
		}
		clientDeclaration := service.clientPkg.Name + "." + service.clientType
		if service.protocol != "grpc" && service.protocol != "adapter" {
			clientDeclaration = "*" + clientDeclaration
		}
		if service.protocol == "grpc" {
			fmt.Fprintf(&source, "\n// %s calls the %s service with its gRPC client.\ntype %s struct { client %s; connection *grpc.ClientConn; credentials *factory.GRPCServiceCredentials; factory.ServiceHandle }\n", service.name, service.name, service.name, clientDeclaration)
		} else {
			fmt.Fprintf(&source, "\n// %s calls the %s service with its client.\ntype %s struct { client %s; factory.ServiceHandle }\n", service.name, service.name, service.name, clientDeclaration)
		}
		parameters, authSetup := "", ""
		if service.config.Auth.Audience != "" {
			parameters = ", credentials ...platform.Credentials"
			authSetup = fmt.Sprintf("if len(credentials) == 0 || credentials[0] == nil { return nil, errors.New(%q) }; serviceHTTPClient := factory.NewAuthenticatedHTTPClient(credentials[0], %q);\n\t", service.key+" requires credentials", service.config.Auth.Audience)
		}
		if service.protocol == "grpc" {
			parameters = ", credentialSource platform.Credentials, tlsConfig *tls.Config, dialOptions ...grpc.DialOption"
		}
		calls := service.config.Calls
		if service.protocol == "adapter" {
			fmt.Fprintf(&source, "\n// New%s creates the typed handle for %s.\nfunc New%s(impl %s) *%s {\n", service.name, service.name, service.name, clientDeclaration, service.name)
			fmt.Fprintf(&source, "\tpolicy := factory.Policy{Dependency: %q, Attempts: %d, Base: %s, Max: %s, Timeout: %s, Failures: %d, Cooldown: %s}\n\treturn &%s{client: impl, ServiceHandle: factory.NewServiceHandle(policy)}\n}\n", service.key, calls.Attempts, durationLiteral(calls.Base), durationLiteral(calls.Max), durationLiteral(calls.Timeout), calls.Failures, durationLiteral(calls.Cooldown), service.name)
		} else {
			fmt.Fprintf(&source, "\n// New%s creates the typed handle for %s.\nfunc New%s(serverURL string%s) (*%s, error) {\n", service.name, service.name, service.name, parameters, service.name)
			fields := "client: client"
			switch service.protocol {
			case "grpc":
				source.WriteString("\tif credentialSource == nil { return nil, errors.New(\"service requires credentials\") }\n\tif tlsConfig == nil { tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12} } else { tlsConfig = tlsConfig.Clone(); if tlsConfig.MinVersion == 0 { tlsConfig.MinVersion = tls.VersionTLS12 } }\n\toptions := append([]grpc.DialOption(nil), dialOptions...)\n\toptions = append(options, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)), grpc.WithUnaryInterceptor(factory.GRPCTraceUnaryClientInterceptor))\n\tconnection, err := grpc.NewClient(serverURL, options...)\n")
				fields = fmt.Sprintf("client: %s.New%sClient(connection), connection: connection, credentials: factory.NewGRPCServiceCredentials(credentialSource, %q)", service.clientPkg.Name, service.name, service.config.Auth.Audience)
			case "go":
				fmt.Fprintf(&source, "\thttpClient, err := factory.NewServiceHTTPClient(serverURL)\n\tif err != nil { return nil, err }\n\tclient, err := %s.NewClient(httpClient)\n", service.clientPkg.Name)
			default:
				fmt.Fprintf(&source, "\t%sclient, err := %s.NewClient(serverURL, %s.WithClient(%s))\n", authSetup, service.clientPkg.Name, service.clientPkg.Name, serviceHTTPClient(service.config.Auth.Audience))
			}
			source.WriteString("\tif err != nil { return nil, err }\n")
			fmt.Fprintf(&source, "\tpolicy := factory.Policy{Dependency: %q, Attempts: %d, Base: %s, Max: %s, Timeout: %s, Failures: %d, Cooldown: %s}\n\treturn &%s{%s, ServiceHandle: factory.NewServiceHandle(policy)}, nil\n}\n", service.key, calls.Attempts, durationLiteral(calls.Base), durationLiteral(calls.Max), durationLiteral(calls.Timeout), calls.Failures, durationLiteral(calls.Cooldown), service.name, fields)
		}
		if service.protocol == "grpc" {
			fmt.Fprintf(&source, "\n// Close closes the connection to %s.\nfunc (handle *%s) Close() error { return handle.connection.Close() }\n", service.name, service.name)
		}
		fmt.Fprintf(&source, "\n// With%sPolicy returns a handle that uses the feature's call policy.\nfunc (handle *%s) With%sPolicy(policy factory.Policy) *%s {\n\tcopy := *handle\n\tcopy.ServiceHandle = handle.ServiceHandle.WithPolicy(policy)\n\treturn &copy\n}\n", service.name, service.name, service.name, service.name)
		if err := writeServiceMethods(&source, service); err != nil {
			return err
		}
		if service.hasOutboxOperation() {
			if slices.Contains(service.config.Repeatable, outboxOperation) {
				return fmt.Errorf("%s: %s must be single-attempt", service.key, outboxOperation)
			}
			fmt.Fprintf(&source, "\n// Send delivers one outbox event with the folder's client and policy.\nfunc (handle *%s) Send(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {\n\t_, err := handle.%s(platform.WithTrace(ctx, event.TraceID), %s.%sReq{Data: bytes.NewReader(event.Body)}, %s.%sParams{IdempotencyKey: event.DeliveryKey(delivery)})\n\tif errors.Is(err, factory.ErrBreakerOpen) { return platform.ErrUnavailable }; return err\n}\n", service.name, outboxOperation, service.clientPkg.Name, outboxOperation, service.clientPkg.Name, outboxOperation)
		}
	}
	data, err := format.Source([]byte(source.String()))
	if err != nil {
		return fmt.Errorf("format generated service handles: %w\n%s", err, source.String())
	}
	return os.WriteFile(filepath.Join(root, "app", "zz_services.go"), data, 0o600)
}

func (service servicePackage) hasOutboxOperation() bool {
	if service.protocol != "http" {
		return false
	}
	client := service.clientPkg.Types.Scope().Lookup(service.clientType)
	if client == nil {
		return false
	}
	method, _, _ := types.LookupFieldOrMethod(client.Type(), true, service.clientPkg.Types, outboxOperation)
	return method != nil
}

func serviceHTTPClient(audience string) string {
	if audience != "" {
		return "serviceHTTPClient"
	}
	return "factory.NewOutsideHTTPClient()"
}

func writeServiceMethods(source *strings.Builder, service *servicePackage) error {
	clientType := service.clientPkg.Types.Scope().Lookup(service.clientType).Type()
	methods := types.NewMethodSet(types.NewPointer(clientType))
	if _, ok := clientType.Underlying().(*types.Interface); ok {
		methods = types.NewMethodSet(clientType)
	}
	known := map[string]bool{}
	for index := 0; index < methods.Len(); index++ {
		method := methods.At(index).Obj()
		if !method.Exported() {
			continue
		}
		signature := method.Type().(*types.Signature)
		errorOnly := service.protocol == "adapter" && signature.Results().Len() == 1 && typeName(signature.Results().At(0).Type()) == "error"
		if signature.Params().Len() == 0 || (!errorOnly && (signature.Results().Len() != 2 || typeName(signature.Results().At(1).Type()) != "error")) || typeName(signature.Params().At(0).Type()) != "context.Context" {
			if service.protocol == "adapter" {
				return fmt.Errorf("%s.%s: adapter methods must accept context and return error or (value, error)", service.name, method.Name())
			}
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
			argumentType := args.At(i).Type()
			variadic := signature.Variadic() && i == args.Len()-1
			if variadic {
				argumentType = argumentType.(*types.Slice).Elem()
			}
			parameterType := types.TypeString(argumentType, func(pkg *types.Package) string {
				if pkg.Path() == service.clientPkg.PkgPath {
					return service.clientPkg.Name
				}
				return pkg.Name()
			})
			if variadic {
				parameterType = "..." + parameterType
			}
			params[i] = name + " " + parameterType
			callArgs[i] = name
		}
		callArgs[0] = "executionContext"
		if signature.Variadic() && service.protocol != "grpc" {
			callArgs[len(callArgs)-1] += "..."
		}
		if errorOnly {
			fmt.Fprintf(source, "\n// %s calls %s.%s with the client.\nfunc (handle *%s) %s(%s) error {\n\t_, err := factory.CallService(ctx, handle.ServiceHandle, %t, func(executionContext context.Context) (struct{}, error) { return struct{}{}, handle.client.%s(%s) })\n\treturn err\n}\n", operation, service.name, operation, service.name, operation, strings.Join(params, ", "), slices.Contains(service.config.Repeatable, operation), operation, strings.Join(callArgs, ", "))
			continue
		}
		resultType := signature.Results().At(0).Type()
		resultName := types.TypeString(resultType, func(pkg *types.Package) string {
			if pkg.Path() == service.clientPkg.PkgPath {
				return service.clientPkg.Name
			}
			return pkg.Name()
		})
		if service.protocol == "grpc" {
			if !signature.Variadic() || args.Len() < 3 {
				return fmt.Errorf("%s.%s: gRPC method must accept call options", service.name, operation)
			}
			callOptions := callArgs[len(callArgs)-1]
			if typeName(args.At(args.Len()-1).Type().(*types.Slice).Elem()) != "grpc.CallOption" {
				return fmt.Errorf("%s.%s: gRPC method options must use grpc.CallOption", service.name, operation)
			}
			callArgs[len(callArgs)-1] = "append(append([]grpc.CallOption(nil), " + callOptions + "...), grpc.PerRPCCredentials(tokenSource))..."
			fmt.Fprintf(source, "\n// %s calls %s.%s with the gRPC client.\nfunc (handle *%s) %s(%s) (%s, error) {\n\treturn factory.RunGRPCService(ctx, handle.ServiceHandle, %t, handle.credentials, func(executionContext context.Context, tokenSource credentials.PerRPCCredentials) (%s, error) {\n\t\tvar zeroResult %s\n\t\tresult, err := handle.client.%s(%s)\n\t\tif err != nil { return zeroResult, err }\n", operation, service.name, operation, service.name, operation, strings.Join(params, ", "), resultName, slices.Contains(service.config.Repeatable, operation), resultName, resultName, operation, strings.Join(callArgs, ", "))
		} else {
			mappedError := "err"
			if service.protocol == "http" && operation == outboxOperation {
				mappedError = "factory.OutboxHTTPError(err)"
			}
			fmt.Fprintf(source, "\n// %s calls %s.%s with the client.\nfunc (handle *%s) %s(%s) (%s, error) {\n\treturn factory.CallService(ctx, handle.ServiceHandle, %t, func(executionContext context.Context) (%s, error) {\n\t\tvar zeroResult %s\n\t\tresult, err := handle.client.%s(%s)\n\t\tif err != nil { return zeroResult, %s }\n", operation, service.name, operation, service.name, operation, strings.Join(params, ", "), resultName, slices.Contains(service.config.Repeatable, operation), resultName, resultName, operation, strings.Join(callArgs, ", "), mappedError)
		}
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
		cases = append(cases, fmt.Sprintf("case *%s.%s: return nil, factory.MapServiceStatus(%d)", service.clientPkg.Name, name, status))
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
