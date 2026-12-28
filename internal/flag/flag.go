// Package flag binds a registry name to its value type.
package flag

// Key identifies a flag declared by the service.
type Key[T bool | string | int64] struct{ name string }

// New binds the registry name to T.
func New[T bool | string | int64](name string) Key[T] { return Key[T]{name: name} }

// Name returns the registry key.
func (key Key[T]) Name() string { return key.name }
