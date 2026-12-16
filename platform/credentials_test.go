package platform

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

func TestClientCredentialsSharesAndRefreshesTokens(test *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.FormValue("audience") != "parking-warehouse" {
			test.Errorf("audience=%q", request.FormValue("audience"))
		}
		count := requests.Add(1)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(writer, `{"access_token":"secret-%d","token_type":"Bearer","expires_in":11}`, count)
	}))
	defer server.Close()
	source := (ClientCredentials{Context: context.Background(), ClientID: "client", ClientSecret: "secret", TokenURL: server.URL}).For("parking-warehouse")
	var group sync.WaitGroup
	for range 100 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := source.Token(); err != nil {
				test.Error(err)
			}
		}()
	}
	group.Wait()
	if requests.Load() != 1 {
		test.Fatalf("token requests=%d, want one", requests.Load())
	}
	time.Sleep(1200 * time.Millisecond)
	if _, err := source.Token(); err != nil {
		test.Fatal(err)
	}
	if requests.Load() != 2 {
		test.Fatalf("refreshed token requests=%d, want two", requests.Load())
	}
}

func TestFixedCredentialsUsesStaticTokenSource(test *testing.T) {
	token, err := FixedCredentials(&oauth2.Token{AccessToken: "fixture-token", TokenType: "Bearer"}).For("unused").Token()
	if err != nil || token.AccessToken != "fixture-token" {
		test.Fatal("fixed token source did not return its fixture")
	}
}
