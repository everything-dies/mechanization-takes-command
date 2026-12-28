package main

import (
	"errors"
	"go/ast"
	"time"
)

func (feature *Feature) checkCache() error {
	if !feature.readOnly() || feature.Resource != nil || feature.Idempotent || (feature.Work != "steps" && feature.Work != "list") {
		return errors.New("cache requires a read-only HTTP steps or list route without a resource")
	}
	if feature.Audit.Action != "" {
		return errors.New("cache cannot be used with audit: a cache hit skips Steps, so a cached route does not write")
	}
	if feature.Cache == nil {
		return errors.New("cache must be an object")
	}
	if ttl, err := time.ParseDuration(feature.Cache.TTL); err != nil || ttl <= 0 {
		return errors.New("cache.ttl must be a positive duration")
	}
	if feature.Cache.Entries < 1 {
		return errors.New("cache.entries must be a positive whole number")
	}
	return nil
}

func filterUsesCaller(filter *ast.FuncDecl) bool {
	names := filter.Type.Params.List[0].Names
	if filter.Body == nil || len(names) == 0 || names[0].Name == "_" {
		return false
	}
	for node := range ast.Preorder(filter.Body) {
		if name, ok := node.(*ast.Ident); ok && name.Obj != nil && name.Obj == names[0].Obj {
			return true
		}
	}
	return false
}

// stepsEnvParameter is the position of env in Steps(ctx, env, [resource], input).
const stepsEnvParameter = 1

// parameter returns the name of the function's parameter at the position, or nil when it has none.
func parameter(function *ast.FuncDecl, position int) *ast.Ident {
	for _, field := range function.Type.Params.List {
		if position < max(len(field.Names), 1) {
			if len(field.Names) == 0 {
				return nil
			}
			return field.Names[position]
		}
		position -= max(len(field.Names), 1)
	}
	return nil
}

// envUsesCaller reports whether the function reads env.Caller, or lets the whole env out of its reach (an
// assignment, an argument or a return value), where a helper could read env.Caller.
func envUsesCaller(function *ast.FuncDecl, position int) bool {
	env := parameter(function, position)
	if function.Body == nil || env == nil || env.Name == "_" {
		return false
	}
	reads := map[*ast.Ident]bool{}
	for node := range ast.Preorder(function.Body) {
		if selector, ok := node.(*ast.SelectorExpr); ok {
			if name, isName := selector.X.(*ast.Ident); isName && name.Obj != nil && name.Obj == env.Obj {
				reads[name] = selector.Sel.Name != "Caller"
			}
		}
	}
	for node := range ast.Preorder(function.Body) {
		if name, ok := node.(*ast.Ident); ok && name.Obj != nil && name.Obj == env.Obj && !reads[name] {
			return true
		}
	}
	return false
}
