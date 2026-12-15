package e2e_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/auth/authoidc/oidctest"
)

// The issuer's clients, as a deployment registers them (§33.1): the
// console's, confidential, and the CLI's, public. The apps that view on a
// person's behalf (§33.8) have clients of their own.
const (
	pageClient  = "shale"
	pageSecret  = "s3cret"
	cliClient   = "shale-cli"
	appRedirect = "http://127.0.0.1/cb"
	otherApi    = "urn:test:api:other"
	strayClient = "somebody-else"
	kioskClient = "kiosk-client"
)

// newIssuer is the test's OIDC issuer, payday's oidctest, which holds a
// client to what a real issuer holds it to. The console's client takes a
// callback on any loopback port, which is where the e2e listeners are.
func newIssuer(t *testing.T) *oidctest.Issuer {
	is := oidctest.New(t)
	is.Register(oidctest.Client{Id: pageClient, Secret: pageSecret, Redirects: []string{"http://127.0.0.1/oidc/callback"}})
	is.Register(oidctest.Client{Id: cliClient, Redirects: []string{"http://127.0.0.1/callback", "http://[::1]/callback"}, Audiences: []string{shaleApi, otherApi}})
	for _, c := range []string{portalClient, kioskClient, strayClient} {
		is.Register(oidctest.Client{Id: c, Redirects: []string{appRedirect}, Audiences: []string{shaleApi, otherApi}})
	}

	return is
}

// postLogout lets a sign-out come back to these origins, as a deployment
// registers its listeners' roots.
func postLogout(is *oidctest.Issuer, origins ...string) {
	vs := []string{}
	for _, o := range origins {
		vs = append(vs, o+"/")
	}
	is.Register(oidctest.Client{Id: pageClient, Secret: pageSecret, Redirects: []string{"http://127.0.0.1/oidc/callback"}, PostLogout: vs})
}

// issued is what the issuer answers a client's sign-in with.
type issued struct {
	Access string `json:"access_token"`
	Id     string `json:"id_token"`
}

// tokensFor is a sign-in of `sub` by a public client through the
// authorization code grant with PKCE, as an app's page or the CLI makes
// one, asking for an access token for `aud`.
func tokensFor(t *testing.T, is *oidctest.Issuer, client, sub, aud string) issued {
	t.Helper()
	is.SignInAs(sub)
	verifier := strings.Repeat("v", 48)
	sum := sha256.Sum256([]byte(verifier))
	redirect := appRedirect
	if client == cliClient {
		redirect = "http://127.0.0.1:1/callback"
	}
	q := url.Values{
		"response_type": {"code"}, "client_id": {client}, "redirect_uri": {redirect},
		"scope": {"openid"}, "state": {"s"}, "nonce": {"n"},
		"code_challenge": {base64.RawURLEncoding.EncodeToString(sum[:])}, "code_challenge_method": {"S256"},
	}
	if aud != "" {
		q.Set("audience", aud)
	}
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := noFollow.Get(is.URL + "/authorize?" + q.Encode())
	require.NoError(t, err)
	resp.Body.Close()
	loc, err := url.Parse(resp.Header.Get("Location"))
	require.NoError(t, err)
	code := loc.Query().Get("code")
	require.NotEmpty(t, code, "the issuer issued no code: %s", loc.Query().Get("error_description"))

	resp, err = http.PostForm(is.URL+"/token", url.Values{
		"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {redirect},
		"client_id": {client}, "code_verifier": {verifier},
	})
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var v issued
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&v))

	return v
}

// accessToken is a person's access token for `aud`, issued to `client`.
func accessToken(t *testing.T, is *oidctest.Issuer, client, sub, aud string) string {
	return tokensFor(t, is, client, sub, aud).Access
}
