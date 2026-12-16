package platform

import "golang.org/x/oauth2"

// Credentials gives an OAuth 2.0 token source for each audience.
type Credentials interface {
	For(audience string) oauth2.TokenSource
}
