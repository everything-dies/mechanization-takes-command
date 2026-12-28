// Package allocation assigns subjects deterministically to weighted test variants.
package allocation

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// Variant is one named experiment arm with an integer relative weight.
type Variant struct {
	Name   string
	Weight uint64
}

// Choose assigns a subject to a variant using a stable hash of subject and test.
func Choose(subject string, test string, variants []Variant) (string, error) {
	if subject == "" || test == "" || len(variants) == 0 {
		return "", errors.New("subject, test and variants are required")
	}
	var total uint64
	names := make(map[string]bool, len(variants))
	for _, variant := range variants {
		if variant.Name == "" || names[variant.Name] || variant.Weight == 0 || ^uint64(0)-total < variant.Weight {
			return "", errors.New("variant names and positive, non-overflowing weights are required")
		}
		names[variant.Name] = true
		total += variant.Weight
	}
	hash := sha256.Sum256([]byte(test + "\x00" + subject))
	point := binary.BigEndian.Uint64(hash[:8]) % total
	for _, variant := range variants {
		if point < variant.Weight {
			return variant.Name, nil
		}
		point -= variant.Weight
	}
	return "", errors.New("allocation point was outside its weight range")
}
