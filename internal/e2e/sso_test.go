package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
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

	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/auth/authoidc/oidctest"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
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
		c.Auth.Oidc.CliClientId = cliClient
		c.Auth.Oidc.Audience = shaleApi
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
	bob, err := c.running.CP.Identity.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)

	// How one signs in here: the issuer, and no password; the CLI's client
	// and what its tokens are for.
	resp, b := get(t, http.DefaultClient, tenant+"/session/ways")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ways cmd.Ways
	require.NoError(t, json.Unmarshal(b, &ways))
	require.Equal(t, cmd.Ways{Password: false, Sso: true, Issuer: is.URL, Login: "/oidc/login", CliClientId: cliClient, Audience: shaleApi}, ways)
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
	require.Empty(t, ways.CliClientId, "no client for the CLI")
}

// keptAccess is the access token a login file keeps.
func keptAccess(t *testing.T, file string) (access, id string) {
	t.Helper()
	b, err := os.ReadFile(file)
	require.NoError(t, err)
	var v struct {
		Access string `json:"access_token"`
		Id     string `json:"id_token"`
	}
	require.NoError(t, json.Unmarshal(b, &v))

	return v.Access, v.Id
}

// The CLI signs a person in through the issuer with payday's terminal
// sign-in (§33.1) and presents the access token it keeps, for Shale's API,
// on every call to either surface, as operators only. What the API takes
// is that access token: issued to the CLI's client, for Shale's API, of
// the access-token type. An ID token is no credential, whatever its
// audience says, and neither is a token issued to an app's client, which
// views on a person's behalf through a delegation and does not call as
// them; and there is no route that trades a token for a session.
func TestSsoCli(t *testing.T) {
	c, is, tenant, clusterBase := ssoCluster(t)
	ctx := context.Background()
	admin, err := c.running.CP.Identity.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	bob, err := c.running.CP.Identity.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	cfg, login, calls, bearer := cliSignIns(t, c, is, tenant, clusterBase)
	tconn, err := grpc.NewClient(c.running.TenantAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer tconn.Close()

	// Somebody who is not an operator signs in at the issuer, and calls
	// nothing with it.
	te, ce := calls(login(bob))
	require.Equal(t, codes.Unauthenticated, status.Code(te), "operators only")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "operators only")

	// An operator calls both surfaces with the one login.
	tok := login(admin)
	te, ce = calls(tok)
	require.NoError(t, te)
	require.NoError(t, ce)
	_, err = api.NewSetServiceClient(tconn).Add(bearer(tok), api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "from-cli"}.Build())
	require.NoError(t, err)

	// An access token typed `JWT`, as Ory Hydra signs every one, is no
	// credential without `auth.oidc.untyped_access_token`
	// (TestSsoHydraAccessTokens).
	is.UntypedAccessToken(true)
	te, ce = calls(login(admin))
	is.UntypedAccessToken(false)
	require.Equal(t, codes.Unauthenticated, status.Code(te), "typed JWT")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "typed JWT")
	tok = login(admin)

	// The ID token of that same sign-in is not a credential.
	_, id := keptAccess(t, cfg.Client.LoginFile)
	te, ce = calls(id)
	require.Equal(t, codes.Unauthenticated, status.Code(te), "an ID token")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "an ID token")

	// Nor is an ID token whose audience is Shale's API and which names the
	// CLI's client and an identifier, as one an issuer issued to a client
	// registered under the API's name would: it is not of the access-token
	// type.
	is.Register(oidctest.Client{Id: shaleApi, Redirects: []string{appRedirect}})
	is.Claims(map[string]any{"client_id": cliClient, "jti": "an-id-token"})
	apiIdToken := tokensFor(t, is, shaleApi, admin.Id.String(), "").Id
	is.Claims(nil)
	te, ce = calls(apiIdToken)
	require.Equal(t, codes.Unauthenticated, status.Code(te), "an ID token for the API's audience")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "an ID token for the API's audience")

	// Nor is an access token for Shale's API issued to an app's client.
	te, ce = calls(accessToken(t, is, portalClient, admin.Id.String(), shaleApi))
	require.Equal(t, codes.Unauthenticated, status.Code(te), "an app's token")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "an app's token")

	// Nor one of the CLI's for another API.
	te, ce = calls(accessToken(t, is, cliClient, admin.Id.String(), otherApi))
	require.Equal(t, codes.Unauthenticated, status.Code(te), "another API's token")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "another API's token")

	// And no listener trades a token for a session.
	for _, base := range []string{tenant, clusterBase} {
		b, _ := json.Marshal(map[string]string{"id_token": id})
		resp, err := http.Post(base+"/sso/token", "application/json", bytes.NewReader(b))
		require.NoError(t, err)
		resp.Body.Close()
		require.Empty(t, resp.Cookies(), base)
		require.NotEqual(t, http.StatusNoContent, resp.StatusCode, base)
	}
}

// cliSignIns signs people in as the CLI does, through the device grant,
// into one login file, and calls a method of each surface with the access
// token that file keeps.
func cliSignIns(t *testing.T, c *cluster, is *oidctest.Issuer, tenant, clusterBase string) (
	cfg *cmd.Config,
	login func(identity.Person) string,
	calls func(tok string) (tenantErr, clusterErr error),
	bearer func(tok string) context.Context,
) {
	t.Helper()
	ctx := context.Background()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	v := *c.cfg
	cfg = &v
	cfg.Client.Addr, cfg.Client.Web = "http://"+c.running.TenantAddr, tenant
	cfg.Client.ClusterAddr, cfg.Client.ClusterWeb = "http://"+c.running.ClusterAddr, clusterBase
	cfg.Client.LoginFile = filepath.Join(t.TempDir(), "shale", "login.json")
	is.ApproveAfter(1)
	login = func(who identity.Person) string {
		t.Helper()
		is.SignInAs(who.Id.String())
		var out bytes.Buffer
		require.NoError(t, cli.LoginSso(ctx, cfg, &out, authoidc.LoginOptions{Device: true}))
		info, err := os.Stat(cfg.Client.LoginFile)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		access, _ := keptAccess(t, cfg.Client.LoginFile)

		return access
	}
	tconn, err := grpc.NewClient(c.running.TenantAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { tconn.Close() })
	cconn, err := grpc.NewClient(c.running.ClusterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { cconn.Close() })
	bearer = func(tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}
	calls = func(tok string) (tenantErr, clusterErr error) {
		_, tenantErr = api.NewSetServiceClient(tconn).List(bearer(tok), api.SetListRequest_builder{}.Build())
		_, clusterErr = api.NewNodeServiceClient(cconn).List(bearer(tok), api.NodeListRequest_builder{}.Build())
		return
	}

	return cfg, login, calls, bearer
}

// Ory Hydra types every token it signs `JWT`, access tokens too, and
// `auth.oidc.untyped_access_token` takes such an access token wherever one
// is read (§33.1, §33.8): the CLI's on every call, as operators only, and a
// person's that an app starts a delegation with. It is held to all else an
// access token is: an ID token is still none -- not even one addressed to
// Shale's API, as an issuer would issue a client registered under the API's
// name, which carries the nonce only an ID token does -- and neither is an
// app's token called with, nor the CLI's for another API. A token typed
// at+jwt is taken as before.
func TestSsoHydraAccessTokens(t *testing.T) {
	c, is, tenant, clusterBase := ssoCluster(t, func(c *cmd.Config) {
		c.Auth.Oidc.UntypedAccessToken = true
		c.Auth.Delegation = cmd.DelegationConfig{
			Audience: shaleApi,
			Clients:  map[string]string{portalClient: "portal"},
			Persons:  cmd.DelegationPersonsTenant,
		}
	})
	is.UntypedAccessToken(true)
	ctx := context.Background()
	id := c.running.CP.Identity
	admin, err := id.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	bob, err := id.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	cfg, login, calls, _ := cliSignIns(t, c, is, tenant, clusterBase)

	// The CLI: an operator calls both surfaces, and nobody else either.
	te, ce := calls(login(admin))
	require.NoError(t, te)
	require.NoError(t, ce)
	_, idToken := keptAccess(t, cfg.Client.LoginFile)
	te, ce = calls(login(bob))
	require.Equal(t, codes.Unauthenticated, status.Code(te), "operators only")
	require.Equal(t, codes.Unauthenticated, status.Code(ce), "operators only")

	refused := func(tok, why string) {
		t.Helper()
		te, ce := calls(tok)
		require.Equal(t, codes.Unauthenticated, status.Code(te), why)
		require.Equal(t, codes.Unauthenticated, status.Code(ce), why)
	}
	refused(idToken, "an ID token")
	refused(accessToken(t, is, portalClient, admin.Id.String(), shaleApi), "an app's token")
	refused(accessToken(t, is, cliClient, admin.Id.String(), otherApi), "another API's token")
	is.Register(oidctest.Client{Id: shaleApi, Redirects: []string{appRedirect}})
	is.Claims(map[string]any{"client_id": cliClient, "jti": "an-id-token"})
	apiIdToken := tokensFor(t, is, shaleApi, admin.Id.String(), "").Id
	is.Claims(nil)
	refused(apiIdToken, "an ID token for the API's audience")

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

	// And a token typed at+jwt, on both paths, as before.
	is.UntypedAccessToken(false)
	te, ce = calls(login(admin))
	require.NoError(t, te)
	require.NoError(t, ce)
	require.NoError(t, start(accessToken(t, is, portalClient, bob.Id.String(), shaleApi)))
}
