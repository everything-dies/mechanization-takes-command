package platform

import "testing"

func TestIdentityCanIncludesReadInWrite(test *testing.T) {
	identity := Identity{Grants: map[string][]string{"berlin": {"write"}, "*": {"read"}}}
	if !identity.Can("berlin", "write") || !identity.Can("munich", "read") ||
		identity.Can("munich", "write") || identity.Can("", "read") {
		test.Fatal("local and wildcard grants did not apply to their expected scopes")
	}
	delete(identity.Grants, "*")
	if !identity.Can("berlin", "read") || identity.Can("munich", "read") {
		test.Fatal("write did not imply read in its own tenant")
	}
}
