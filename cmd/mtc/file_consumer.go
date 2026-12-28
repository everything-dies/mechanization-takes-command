package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

func (feature *Feature) fileProblems(hasExclusive bool) []string {
	file := feature.File
	var problems []string
	if file.Bucket == "" {
		problems = append(problems, "file.bucket is required")
	}
	if file.Name == "" {
		problems = append(problems, "file.name is required")
	}
	if file.Format != "csv" {
		problems = append(problems, "file.format must be csv")
	}
	if file.MaxBytes <= 0 {
		problems = append(problems, "file.maxBytes must be positive")
	}
	if file.MaxRows <= 0 {
		problems = append(problems, "file.maxRows must be positive")
	}
	if !hasExclusive {
		problems = append(problems, `file consumer needs "exclusive": "region"`)
	} else if feature.Exclusive != "region" {
		problems = append(problems, "exclusive must be region")
	}
	if feature.Mode == "latest" {
		problems = append(problems, `file consumer cannot use mode "latest"`)
	}
	if feature.Ingress.Kind == "push" {
		problems = append(problems, `file consumer cannot use ingress.kind "push"`)
	}
	grant, found := feature.Files[file.Bucket]
	switch {
	case !found:
		problems = append(problems, fmt.Sprintf("file.bucket requires a files.%s grant", file.Bucket))
	case grant.Mode != "read":
		problems = append(problems, fmt.Sprintf("files.%s must grant read", file.Bucket))
	case file.MaxBytes > grant.Limit:
		problems = append(problems, fmt.Sprintf("file.maxBytes must not exceed files.%s.limit", file.Bucket))
	}
	for _, bucket := range slices.Sorted(maps.Keys(feature.Files)) {
		grant := feature.Files[bucket]
		if grant.Mode != "read" && grant.Mode != "write" {
			problems = append(problems, fmt.Sprintf("files.%s.mode must be read or write", bucket))
		}
		if grant.Limit <= 0 {
			problems = append(problems, fmt.Sprintf("files.%s.limit must be positive", bucket))
		}
	}
	return problems
}

func eventStringField(event *ast.TypeSpec, name string) string {
	if event == nil {
		return ""
	}
	structure, ok := event.Type.(*ast.StructType)
	if !ok {
		return ""
	}
	var selected string
	for _, field := range structure.Fields.List {
		tag := ""
		if field.Tag != nil {
			raw, _ := strconv.Unquote(field.Tag.Value)
			tag = reflect.StructTag(raw).Get("json")
		}
		if tag == "-" {
			continue
		}
		jsonName, _, _ := strings.Cut(tag, ",")
		for _, identifier := range field.Names {
			if !identifier.IsExported() || (jsonName != name && (jsonName != "" || identifier.Name != name)) {
				continue
			}
			if selected != "" || types.ExprString(field.Type) != "string" {
				return ""
			}
			selected = identifier.Name
		}
	}
	return selected
}

func (feature *Feature) fileWiring() string {
	file := feature.File
	code := fmt.Appendf(nil, `File: &factory.FileImport[Event]{
		Bucket: %q,
		Name: func(event Event) string { return event.%s },
		MaxBytes: %d,
		MaxRows: %d,
		Policies: map[string]factory.FilePolicy{
	`, file.Bucket, file.field, file.MaxBytes, file.MaxRows)
	for _, bucket := range slices.Sorted(maps.Keys(feature.Files)) {
		grant := feature.Files[bucket]
		code = fmt.Appendf(code, "%q: {Mode: %q, Limit: %d},\n", bucket, grant.Mode, grant.Limit)
	}
	return string(append(code, "},\n},\n"...))
}
