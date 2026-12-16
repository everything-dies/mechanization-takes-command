package platform

import (
	"context"
	"net/url"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// Credentials gives an OAuth 2.0 token source for each audience.
type Credentials interface {
	For(audience string) oauth2.TokenSource
}

// ClientCredentials exchanges a client identity for cached audience tokens.
type ClientCredentials struct {
	Context      context.Context
	ClientID     string
	ClientSecret string
	TokenURL     string
	Scopes       []string
}

// For returns a reusable client-credentials token source for an audience.
func (credentials ClientCredentials) For(audience string) oauth2.TokenSource {
	ctx := credentials.Context
	if ctx == nil {
		ctx = context.Background()
	}
	configuration := clientcredentials.Config{
		ClientID: credentials.ClientID, ClientSecret: credentials.ClientSecret, TokenURL: credentials.TokenURL,
		Scopes: credentials.Scopes, EndpointParams: url.Values{"audience": {audience}},
	}
	return oauth2.ReuseTokenSource(nil, configuration.TokenSource(ctx))
}

// FixedCredentials returns the supplied token through the standard static source for tests.
func FixedCredentials(token *oauth2.Token) Credentials {
	return fixedCredentials{token: token}
}

type fixedCredentials struct{ token *oauth2.Token }

func (credentials fixedCredentials) For(string) oauth2.TokenSource {
	return oauth2.StaticTokenSource(credentials.token)
}
