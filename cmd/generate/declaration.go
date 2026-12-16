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
		if err := scanJSONValue(decoder); err != nil {
			return nil, err
		}
	}
	_, err := decoder.Token()
	return fields, err
}

func scanJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		_, err = objectFields(decoder)
	case json.Delim('['):
		for decoder.More() {
			if valueError := scanJSONValue(decoder); valueError != nil {
				return valueError
			}
		}
		_, err = decoder.Token()
	}
	return err
}
