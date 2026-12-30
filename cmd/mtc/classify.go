package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/types"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

type featureCheckTarget struct {
	dir     string
	feature *Feature
}

type classPolicy struct {
	Classes        []string `json:"classes"`
	DefaultAllowed []string `json:"defaultAllowed"`
	PublicClass    string   `json:"publicClass"`
	Restricted     []string `json:"restricted"`
}

func loadClassPolicy(root string) (classPolicy, error) {
	policy := classPolicy{Classes: []string{"public", "internal", "restricted", "secret"}, DefaultAllowed: []string{"public", "internal"}, PublicClass: "public", Restricted: []string{"restricted", "secret"}}
	r, err := os.OpenRoot(root)
	if err != nil {
		return policy, err
	}
	defer func() { _ = r.Close() }()
	f, err := r.Open("store/classes.json")
	if errors.Is(err, os.ErrNotExist) {
		return policy, nil
	}
	if err != nil {
		return policy, err
	}
	defer func() { _ = f.Close() }()
	policy = classPolicy{}
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&policy); err != nil {
		return policy, fmt.Errorf("store/classes.json: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return policy, errors.New("store/classes.json: trailing JSON")
	}
	if len(policy.Classes) == 0 {
		return policy, errors.New("store/classes.json: classes must not be empty")
	}
	if policy.Restricted == nil {
		policy.Restricted = []string{}
	}
	if policy.PublicClass == "" {
		policy.PublicClass = policy.Classes[0]
	}
	for _, c := range append(append(slices.Clone(policy.DefaultAllowed), policy.Restricted...), policy.PublicClass) {
		if !slices.Contains(policy.Classes, c) {
			return policy, fmt.Errorf("store/classes.json: unknown class %q", c)
		}
	}
	return policy, nil
}

func (policy classPolicy) allowed(feature *Feature) ([]string, error) {
	if feature.MaxClass != "" && !slices.Contains(policy.Classes, feature.MaxClass) {
		return nil, fmt.Errorf("invalid maxClass %q", feature.MaxClass)
	}
	for _, c := range feature.AllowedClasses {
		if !slices.Contains(policy.Classes, c) {
			return nil, fmt.Errorf("invalid allowedClasses entry %q", c)
		}
	}
	if feature.AllowedClasses != nil {
		return feature.AllowedClasses, nil
	}
	if feature.MaxClass != "" {
		return policy.Classes[:slices.Index(policy.Classes, feature.MaxClass)+1], nil
	}
	return policy.DefaultAllowed, nil
}

func (policy classPolicy) check(feature *Feature) error {
	allowed, err := policy.allowed(feature)
	if err != nil {
		return err
	}
	if feature.Cache != nil && feature.Cache.Scope == "shared" {
		if feature.Access == "contextual" {
			return errors.New("shared cache requires public maxClass and non-contextual access")
		}
		for _, c := range allowed {
			if c != policy.PublicClass {
				return errors.New("shared cache requires public maxClass and non-contextual access")
			}
		}
	}
	return nil
}

func tagValue(tag, key string) string {
	for tag != "" {
		tag = strings.TrimLeft(tag, " ")
		i := strings.Index(tag, ":\"")
		if i < 0 {
			return ""
		}
		name := tag[:i]
		tag = tag[i+1:]
		end := 1
		for end < len(tag) {
			if tag[end] == '\\' {
				end += 2
				continue
			}
			if tag[end] == '"' {
				break
			}
			end++
		}
		if end >= len(tag) {
			return ""
		}
		value, err := strconv.Unquote(tag[:end+1])
		if err != nil {
			return ""
		}
		if name == key {
			return value
		}
		tag = tag[end+1:]
	}
	return ""
}

func checkFieldClassification(root string, targets []featureCheckTarget) error {
	policy, err := loadClassPolicy(root)
	if err != nil {
		return err
	}
	for _, target := range targets {
		if err := policy.check(target.feature); err != nil {
			return fmt.Errorf("feature %s: %w", target.feature.name, err)
		}
		allowed, _ := policy.allowed(target.feature)
		absDir := target.dir
		if !filepath.IsAbs(absDir) {
			absDir = filepath.Join(root, absDir)
		}
		relative, err := filepath.Rel(root, absDir)
		if err != nil {
			return err
		}
		loaded, err := packages.Load(&packages.Config{Dir: root, Mode: packages.NeedName | packages.NeedTypes}, "./"+filepath.ToSlash(relative))
		if err != nil {
			return err
		}
		if len(loaded) == 0 || loaded[0].Types == nil {
			continue
		}
		for _, name := range []string{"Output", "Row"} {
			obj := loaded[0].Types.Scope().Lookup(name)
			if obj == nil {
				continue
			}
			seen := map[types.Type]bool{}
			var visit func(types.Type, string) error
			visit = func(typ types.Type, path string) error {
				if seen[typ] {
					return nil
				}
				seen[typ] = true
				switch value := typ.Underlying().(type) {
				case *types.Pointer:
					return visit(value.Elem(), path)
				case *types.Slice:
					return visit(value.Elem(), path)
				case *types.Array:
					return visit(value.Elem(), path)
				case *types.Map:
					return visit(value.Elem(), path)
				case *types.Struct:
					for i := 0; i < value.NumFields(); i++ {
						field := value.Field(i)
						if !field.Exported() || strings.Split(tagValue(value.Tag(i), "json"), ",")[0] == "-" {
							continue
						}
						fieldPath := path + "." + field.Name()
						for _, part := range strings.Split(tagValue(value.Tag(i), "mtc"), ",") {
							class, found := strings.CutPrefix(part, "class=")
							if !found {
								continue
							}
							if !slices.Contains(policy.Classes, class) {
								return fmt.Errorf("feature %s: %s has invalid class %q", target.feature.name, fieldPath, class)
							}
							if !slices.Contains(allowed, class) {
								if target.feature.AllowedClasses != nil {
									return fmt.Errorf("feature %s: %s class %s is not in allowedClasses", target.feature.name, fieldPath, class)
								}
								return fmt.Errorf("feature %s: %s class %s is not allowed by maxClass or defaultAllowed", target.feature.name, fieldPath, class)
							}
						}
						if err := visit(field.Type(), fieldPath); err != nil {
							return err
						}
					}
				}
				return nil
			}
			if err := visit(obj.Type(), name); err != nil {
				return err
			}
		}
	}
	return nil
}
