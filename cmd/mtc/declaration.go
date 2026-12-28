package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// declarationFields checks the whole JSON value, including objects inside arrays and maps.
func declarationFields(raw []byte) ([]string, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	opening, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if opening != json.Delim('{') {
		return nil, errors.New("feature.json must contain a JSON object")
	}
	fields, err := objectFields(decoder)
	if err != nil {
		return nil, err
	}
	if _, trailingError := decoder.Token(); !errors.Is(trailingError, io.EOF) {
		return nil, errors.New("trailing data after the JSON object")
	}
	return fields, nil
}

func objectFields(decoder *json.Decoder) ([]string, error) {
	var fields []string
	seen := map[string]bool{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		key, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("expected a JSON object key, got %v", token)
		}
		// The typed decoder treats case variants as the same struct field.
		folded := strings.ToUpper(key)
		if seen[folded] {
			return nil, fmt.Errorf("duplicate JSON key %q", key)
		}
		seen[folded] = true
		fields = append(fields, key)
		children, err := scanJSONValue(decoder)
		if err != nil {
			return nil, err
		}
		if key == "replay" || key == "routes" || key == "guard" || key == "review" || key == "callbackAuth" || key == "callbackFile" || key == "completion" {
			for _, child := range children {
				fields = append(fields, key+"."+child)
			}
		}
	}
	_, err := decoder.Token()
	return fields, err
}

func scanJSONValue(decoder *json.Decoder) ([]string, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		return objectFields(decoder)
	case json.Delim('['):
		for decoder.More() {
			if _, valueError := scanJSONValue(decoder); valueError != nil {
				return nil, valueError
			}
		}
		_, err = decoder.Token()
	}
	return nil, err
}
