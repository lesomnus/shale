package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth/authoidc/oidctest"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
)

// browser is a client with a cookie jar that follows redirects, which is a
// browser as far as a sign-in is concerned.
func browser(t *testing.T) *http.Client {
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)

	return &http.Client{Jar: jar, Timeout: 30 * time.Second}
}

func get(t *testing.T, c *http.Client, u string) (*http.Response, []byte) {
	t.Helper()
	resp, err := c.Get(u)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)

	return resp, b
}

// signOut posts a sign-out as a page on `from` does.
func signOut(t *testing.T, c *http.Client, base, from string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/oidc/logout", nil)
	require.NoError(t, err)
	if from != "" {
		req.Header.Set("Origin", from)
	}
	resp, err := c.Do(req)
	require.NoError(t, err)
	resp.Body.Close()

	return resp
}

// cookieOf is the session cookie a jar holds for a listener, as a header.
func cookieOf(c *http.Client, base, name string) string {
	u, _ := url.Parse(base)
	for _, ck := range c.Jar.Cookies(u) {
		if ck.Name == name {
			return ck.Name + "=" + ck.Value
		}
	}

	return ""
}

func ssoCluster(t *testing.T, opts ...func(*cmd.Config)) (*cluster, *oidctest.Issuer, string, string) {
	is := newIssuer(t)
	c := start(t, append([]func(*cmd.Config){func(c *cmd.Config) {
		c.Auth.Operators = identity.OperatorsConfig{Tenant: "acme", Ttl: time.Second}
		c.Auth.Oidc.Issuer = is.URL
		c.Auth.Oidc.ClientId = pageClient
		c.Auth.Oidc.ClientSecret = pageSecret
		c.Auth.Terminal = cmd.TerminalConfig{ClientId: cliClient, Audience: shaleApi}
		c.Auth.SsoOnly = true
	}}, opts...)...)
	var tenant, clusterHttp string
	require.Eventually(t, func() bool {
		tenant, clusterHttp = c.running.CP.HttpAddr(cmd.SurfaceTenant), c.running.CP.HttpAddr(cmd.SurfaceCluster)
		return tenant != "" && clusterHttp != ""
	}, 10*time.Second, 50*time.Millisecond)
	postLogout(is, "http://"+tenant, "http://"+clusterHttp)

	return c, is, "http://" + tenant, "http://" + clusterHttp
}

// Signing in through the issuer, on both listeners (§33.1): the flow
// carries state, a nonce and PKCE and comes back to the listener it began
// on, and on to the console's page; the session it ends in is the same
// cookie a password mints and answers `GET /session`; the cluster listener
// takes operators only; somebody in no tenant here is refused; a password
// is refused when SSO is the only way.
func TestSsoBrowser(t *testing.T) {
	c, is, tenant, clusterBase := ssoCluster(t)
	ctx := context.Background()
	admin, err := c.running.CP.Identity.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	bob, err := c.roster.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)

	// How one signs in here: the issuer, and no password.
	resp, b := get(t, http.DefaultClient, tenant+"/session/ways")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ways cmd.Ways
	require.NoError(t, json.Unmarshal(b, &ways))
	require.Equal(t, cmd.Ways{Password: false, Sso: true, Issuer: is.URL, Login: "/oidc/login"}, ways)
	body, _ := json.Marshal(map[string]string{"tenant": "acme", "alias": "admin", "password": "anything"})
	resp, err = http.Post(tenant+"/session", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "SSO only: a password is refused")

	// Bob signs in to the tenant listener and lands where he asked to, by
	// way of the listener's return.
	is.SignInAs(bob.Id.String())
	asBob := browser(t)
	resp, _ = get(t, asBob, tenant+"/oidc/login?next="+url.QueryEscape("/session/return?to="+url.QueryEscape(tenant+"/#/cameras")))
	// The console's own page, which a test binary was built without.
	require.Equal(t, strings.TrimPrefix(tenant, "http://"), resp.Request.URL.Host)
	require.Equal(t, "/", resp.Request.URL.Path)
	asked := is.Authorizations()[len(is.Authorizations())-1]
	require.Equal(t, tenant+"/oidc/callback", asked.Get("redirect_uri"))
	require.Equal(t, "S256", asked.Get("code_challenge_method"))
	require.NotEmpty(t, asked.Get("nonce"))

	resp, b = get(t, asBob, tenant+"/session")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var who cmd.Who
	require.NoError(t, json.Unmarshal(b, &who))
	require.Equal(t, "@acme/bob", who.Who)
	require.True(t, who.Sso)
	require.False(t, who.Operator)

	// The cookie is a session like any other: Bob reads, and writes nothing.
	conn, err := grpc.NewClient(c.running.TenantAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	as := metadata.AppendToOutgoingContext(ctx, "cookie", cookieOf(asBob, tenant, "shale_tenant"))
	_, err = api.NewSetServiceClient(conn).List(as, api.SetListRequest_builder{}.Build())
	require.NoError(t, err)
	_, err = api.NewSetServiceClient(conn).Add(as, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "mine"}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// The cluster listener does not sign him in.
	resp, _ = get(t, asBob, clusterBase+"/oidc/login")
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp, _ = get(t, asBob, clusterBase+"/session")
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// The admin, an operator by the team init made, is signed in there, and
	// sent on to the console's origin rather than anywhere else.
	is.SignInAs(admin.Id.String())
	asAdmin := browser(t)
	resp, _ = get(t, asAdmin, clusterBase+"/oidc/login?next="+url.QueryEscape("/session/return?to="+url.QueryEscape(tenant+"/#/hosts")))
	require.Equal(t, strings.TrimPrefix(tenant, "http://"), resp.Request.URL.Host)
	resp, b = get(t, asAdmin, clusterBase+"/session")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, json.Unmarshal(b, &who))
	require.Equal(t, "@acme/admin", who.Who)
	require.True(t, who.Operator)
	cconn, err := grpc.NewClient(c.running.ClusterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer cconn.Close()
	_, err = api.NewNodeServiceClient(cconn).List(metadata.AppendToOutgoingContext(ctx, "cookie", cookieOf(asAdmin, clusterBase, "shale_cluster")), api.NodeListRequest_builder{}.Build())
	require.NoError(t, err)

	// Where a sign-in lands: a path of the listener's own, or a page on an
	// origin this deployment answers at, and nowhere else.
	for _, next := range []string{"https://evil.example/", "//evil.example/", "/session/return?to=" + url.QueryEscape("https://evil.example/")} {
		resp, _ = get(t, asAdmin, tenant+"/oidc/login?next="+url.QueryEscape(next))
		require.Equal(t, strings.TrimPrefix(tenant, "http://"), resp.Request.URL.Host, next)
	}

	// Somebody the issuer vouches for who is in no tenant here is nobody.
	is.SignInAs(pdid.New(2).String())
	resp, _ = get(t, browser(t), tenant+"/oidc/login")
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	// A callback that no flow began is refused.
	resp, _ = get(t, browser(t), tenant+"/oidc/callback?code=x&state=y")
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// Signing out through the issuer is a POST from a page of this
// deployment's (§33.1): it ends this listener's session and then sends the
// browser to the issuer with the hint it needs to end its own and send it
// back. Nothing else ends it: not a GET, which any page can make a browser
// send, and not a POST from another site's page.
func TestSsoSignOutIsAPostFromTheConsole(t *testing.T) {
	c, is, tenant, clusterBase := ssoCluster(t)
	ctx := context.Background()
	admin, err := c.running.CP.Identity.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	is.SignInAs(admin.Id.String())
	b := browser(t)
	get(t, b, tenant+"/oidc/login")
	get(t, b, clusterBase+"/oidc/login")
	signedIn := func(base string) bool {
		resp, _ := get(t, b, base+"/session")
		return resp.StatusCode == http.StatusOK
	}
	require.True(t, signedIn(tenant))
	require.True(t, signedIn(clusterBase))

	// A link, an image, a navigation: a GET ends nothing, on either listener
	// and at either path.
	for _, base := range []string{tenant, clusterBase} {
		for _, path := range []string{"/oidc/logout", "/sso/logout"} {
			get(t, b, base+path)
			require.True(t, signedIn(base), base+path)
		}
	}
	require.Empty(t, is.Logouts())

	// Another site's page posting to either listener is refused, and its
	// answer clears nothing.
	for _, base := range []string{tenant, clusterBase} {
		resp := signOut(t, b, base, "https://evil.example")
		require.Equal(t, http.StatusForbidden, resp.StatusCode, base)
		require.Empty(t, resp.Cookies(), base)
		require.True(t, signedIn(base), base)
	}
	require.Empty(t, is.Logouts())

	// The console signs out of the cluster listener from its own origin, the
	// tenant listener's, and lands back on the console.
	resp := signOut(t, b, clusterBase, tenant)
	require.Equal(t, strings.TrimPrefix(tenant, "http://"), resp.Request.URL.Host)
	require.False(t, signedIn(clusterBase))
	out := is.Logouts()[len(is.Logouts())-1]
	require.NotEmpty(t, out.Get("id_token_hint"))
	require.Equal(t, clusterBase+"/", out.Get("post_logout_redirect_uri"))

	// And of the tenant listener, from its own page.
	resp = signOut(t, b, tenant, tenant)
	require.Equal(t, strings.TrimPrefix(tenant, "http://"), resp.Request.URL.Host)
	require.False(t, signedIn(tenant))
	out = is.Logouts()[len(is.Logouts())-1]
	require.NotEmpty(t, out.Get("id_token_hint"))
	require.Equal(t, tenant+"/", out.Get("post_logout_redirect_uri"))
	require.Equal(t, pageClient, out.Get("client_id"))
}

// Behind an Ingress the cluster listener is another name on 443, and the
// console's guess -- the tenant listener's host one port up -- is a port
// nothing answers on (§40.4). `GET /session/ways` names it instead.
func TestWaysNamesTheClusterListener(t *testing.T) {
	is := newIssuer(t)
	c := start(t, func(c *cmd.Config) {
		c.Auth.Oidc.Issuer = is.URL
		c.Auth.Oidc.ClientId = pageClient
		c.Auth.Oidc.ClientSecret = pageSecret
		c.Auth.Oidc.ClusterOrigin = "https://ops.shale.example"
	})
	var tenant string
	require.Eventually(t, func() bool {
		tenant = c.running.CP.HttpAddr(cmd.SurfaceTenant)
		return tenant != ""
	}, 10*time.Second, 50*time.Millisecond)

	resp, b := get(t, http.DefaultClient, "http://"+tenant+"/session/ways")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ways cmd.Ways
	require.NoError(t, json.Unmarshal(b, &ways))
	require.Equal(t, "https://ops.shale.example", ways.Cluster)
}

// Ory Hydra types every token it signs `JWT`, access tokens too, and
// `auth.oidc.untyped_access_token` takes such an access token where an app
// starts a delegation with a person's (§33.8). It is held to all else an
// access token is: an ID token is still none -- not even one addressed to
// Shale's API, as an issuer would issue a client registered under the API's
// name, which carries the nonce only an ID token does. A token typed
// at+jwt is taken as before.
func TestSsoHydraAccessTokens(t *testing.T) {
	c, is, _, _ := ssoCluster(t, func(c *cmd.Config) {
		c.Auth.Oidc.UntypedAccessToken = true
		c.Auth.Delegation = cmd.DelegationConfig{
			Audience: shaleApi,
			Clients:  map[string]string{portalClient: "portal"},
			Persons:  cmd.DelegationPersonsTenant,
		}
	})
	is.UntypedAccessToken(true)
	ctx := context.Background()
	id := c.roster
	bob, err := id.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	is.Register(oidctest.Client{Id: shaleApi, Redirects: []string{appRedirect}})
	is.Claims(map[string]any{"client_id": cliClient, "jti": "an-id-token"})
	apiIdToken := tokensFor(t, is, shaleApi, bob.Id.String(), "").Id
	is.Claims(nil)

	// An app starts a delegation with the person's token of that shape.
	portal, err := id.AddPerson(ctx, "acme", "portal", "Portal")
	require.NoError(t, err)
	_, err = id.Grant(ctx, "acme", "app", []string{"/roster.DelegationService/Exchange"}, portal.Id)
	require.NoError(t, err)
	_, err = id.Grant(ctx, "acme", "portal-live", []string{"/shale.DelegationService/Live"}, portal.Id)
	require.NoError(t, err)
	conn, err := grpc.NewClient(c.running.TenantAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	start := func(person string) error {
		rd, err := id.Exchange(ctx, "acme", "portal", []string{"/shale.DelegationService/*"})
		require.NoError(t, err)
		_, err = api.NewDelegationServiceClient(conn).Start(
			metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+rd),
			api.DelegationStartRequest_builder{AccessToken: person, Live: true}.Build(),
		)
		return err
	}
	require.Eventually(t, func() bool {
		return start(accessToken(t, is, portalClient, bob.Id.String(), shaleApi)) == nil
	}, 10*time.Second, 200*time.Millisecond)
	err = start(tokensFor(t, is, portalClient, bob.Id.String(), "").Id)
	require.Equal(t, codes.Unauthenticated, status.Code(err), "the portal's ID token")
	err = start(apiIdToken)
	require.Equal(t, codes.Unauthenticated, status.Code(err), "an ID token for the API's audience")

	// And a token typed at+jwt, as before.
	is.UntypedAccessToken(false)
	require.NoError(t, start(accessToken(t, is, portalClient, bob.Id.String(), shaleApi)))
}
