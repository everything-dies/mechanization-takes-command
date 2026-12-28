// Package parking declares the generation steps for the city parking service.
package parking

//go:generate go tool mtc -schema store
//go:generate go tool sqlc generate -f store/sqlc.yaml
//go:generate go tool mtc -tables store
//go:generate go tool mtc
