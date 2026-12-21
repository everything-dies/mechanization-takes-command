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
