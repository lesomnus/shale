package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth/authoidc/oidctest"
	"github.com/lesomnus/payday/pdcmd"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/roster/rostertest"
	"github.com/lesomnus/roster/terminal"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/testroster"
	"github.com/lesomnus/shale/server/core"
)

// atTerminal is `shale` as a person types it, pointed at a cluster, with what
// it keeps in a directory of the test's.
func atTerminal(t *testing.T, c *cluster) func(args ...string) (out, errs string, err error) {
	t.Helper()
	tenant, clusterBase := httpBases(t, c)
	for k, v := range map[string]string{
		"XDG_CONFIG_HOME": t.TempDir(), "SHALE_TOKEN": "",
		"SHALE_CLIENT_WEB": tenant, "SHALE_CLIENT_CLUSTER_WEB": clusterBase,
	} {
		t.Setenv(k, v)
	}

	return func(args ...string) (string, string, error) {
		var out, errs bytes.Buffer
		x := cli.Cmd(&cmd.Config{})
		x.ReadCloser = io.NopCloser(strings.NewReader(""))
		x.Writer, x.ErrWriter = &out, &errs
		err := x.Run(t.Context(), append([]string{"--config=", "--addr", "http://" + c.running.TenantAddr, "--cluster-addr", "http://" + c.running.ClusterAddr}, args...))

		return out.String(), errs.String(), err
	}
}

// asBearer is a call that carries a bearer.
func asBearer(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

// reasonOf is the code a call was refused with, and the reason beside it.
func reasonOf(err error) (codes.Code, string) {
	s := status.Convert(err)
	for _, d := range s.Details() {
		if v, ok := d.(interface{ GetReason() string }); ok {
			return s.Code(), v.GetReason()
		}
	}

	return s.Code(), ""
}

// A person signs in from a command line at the issuer (§33.1), with nothing
// said but where the deployment is, and is then that person for every
// command: on the tenant API as their roles let them, and on the cluster API
// as an operator or not at all. The sign-in renews itself, and signing out
// ends it at the issuer.
func TestACommandLineSignsInThroughTheIssuer(t *testing.T) {
	c, is, tenant, clusterBase := ssoCluster(t)
	// As Ory Hydra types them, with nothing said about it here.
	is.UntypedAccessToken(true)
	ctx := t.Context()
	admin, err := c.roster.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	bob, err := c.roster.AddPerson(ctx, "acme", "bob", "Bob")
	require.NoError(t, err)
	shale := atTerminal(t, c)

	for _, base := range []string{tenant, clusterBase} {
		resp, b := get(t, http.DefaultClient, base+terminal.WayPath)
		require.Equal(t, http.StatusOK, resp.StatusCode, base)
		var w terminal.Way
		require.NoError(t, json.Unmarshal(b, &w))
		require.Equal(t, terminal.Way{Issuer: is.URL, ClientId: cliClient, Audience: shaleApi}, w, base)
	}

	login := func(who pdid.Id) string {
		t.Helper()
		is.SignInAs(who.String())
		is.ApproveAfter(1)
		out, errs, err := shale("auth", "login", "--device")
		require.NoError(t, err, errs)
		return out
	}

	// Bob was never here, and holds no role: the basics are his, and the
	// cluster API is not.
	require.Equal(t, "signed in as @acme/bob\n", login(bob.Id))
	out, _, err := shale("auth", "status")
	require.NoError(t, err)
	require.Contains(t, out, "the server knows it as @acme/bob")
	_, _, err = shale("set", "ls")
	require.NoError(t, err)
	_, _, err = shale("set", "add", `{"alias":"from-bob"}`)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	_, _, err = shale("node", "ls")
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)

	// An operator calls both APIs with the one sign-in, past the end of the
	// access token it began with.
	is.Lifetime(2 * time.Second)
	require.Equal(t, "signed in as @acme/admin\n", login(admin.Id))
	for range 2 {
		_, _, err = shale("node", "ls")
		require.NoError(t, err)
		_, _, err = shale("set", "ls")
		require.NoError(t, err)
		time.Sleep(2100 * time.Millisecond)
	}

	ended := len(is.Revocations())
	out, _, err = shale("auth", "logout")
	require.NoError(t, err)
	require.Equal(t, "signed out\n", out)
	require.Greater(t, len(is.Revocations()), ended)
	_, _, err = shale("set", "ls")
	require.ErrorContains(t, err, "not signed in")
}

// What the APIs take of the issuer's is an access token for Shale's API
// issued to the command line's client (§33.1): no ID token, whatever its
// audience says, none issued to an app's client, which views on a person's
// behalf through a delegation and does not call as them, and none for
// another API. It is good until its person signs out everywhere, which ends
// the streams opened with it as well.
func TestTheAccessTokensTaken(t *testing.T) {
	alsoServes(t, "globex")
	c, is, _, _ := ssoCluster(t)
	is.UntypedAccessToken(true)
	ctx := t.Context()
	admin, err := c.roster.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	tconn, cconn := plainConn(t, c.running.TenantAddr), plainConn(t, c.running.ClusterAddr)
	calls := func(tok string) (tenantErr, clusterErr error) {
		_, tenantErr = api.NewSetServiceClient(tconn).List(asBearer(ctx, tok), &api.SetListRequest{})
		_, clusterErr = api.NewNodeServiceClient(cconn).List(asBearer(ctx, tok), &api.NodeListRequest{})
		return
	}
	refused := func(tok, why string) {
		t.Helper()
		te, ce := calls(tok)
		require.Equal(t, codes.Unauthenticated, status.Code(te), why)
		require.Equal(t, codes.Unauthenticated, status.Code(ce), why)
	}

	who := admin.Id.String()
	good := accessToken(t, is, cliClient, who, shaleApi)
	te, ce := calls(good)
	require.NoError(t, te)
	require.NoError(t, ce)
	// Somebody of another tenant served here is found in theirs, and is no
	// operator.
	zoe, err := c.roster.AddPerson(ctx, "globex", "zoe", "Zoe")
	require.NoError(t, err)
	zoes := asBearer(ctx, accessToken(t, is, cliClient, zoe.Id.String(), shaleApi))
	me, err := api.NewHolderServiceClient(tconn).Me(zoes, &api.HolderMeRequest{})
	require.NoError(t, err)
	require.Equal(t, "globex/zoe", me.GetTenant()+"/"+me.GetAlias())
	_, err = api.NewHolderServiceClient(cconn).Me(zoes, &api.HolderMeRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)

	refused(tokensFor(t, is, cliClient, who, shaleApi).Id, "an ID token")
	refused(accessToken(t, is, portalClient, who, shaleApi), "an app's token")
	refused(accessToken(t, is, cliClient, who, otherApi), "another API's token")
	refused(accessToken(t, is, cliClient, pdid.New(admin.Id.Domain()).String(), shaleApi), "somebody roster does not have")
	is.Register(oidctest.Client{Id: shaleApi, Redirects: []string{appRedirect}})
	is.Claims(map[string]any{"client_id": cliClient, "jti": "an-id-token"})
	apiIdToken := tokensFor(t, is, shaleApi, who, "").Id
	is.Claims(nil)
	refused(apiIdToken, "an ID token for the API's audience")

	set, err := api.NewSetServiceClient(tconn).Add(asBearer(ctx, good), api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "watched"}.Build())
	require.NoError(t, err)
	st, err := api.NewSetServiceClient(tconn).Watch(asBearer(ctx, good), api.SetWatchRequest_builder{
		Filters: []*api.SetFilter{api.SetFilter_builder{Ref: api.SetRef_builder{Id: set.GetId()}.Build()}.Build()},
	}.Build())
	require.NoError(t, err)
	_, err = st.Recv()
	require.NoError(t, err)
	// An `iat` is whole seconds: one issued in the second of a sign-out is
	// refused with those before it.
	time.Sleep(1100 * time.Millisecond)
	require.NoError(t, c.roster.SignOutEverywhere(ctx, admin.Id))
	began := time.Now()
	for err == nil {
		_, err = st.Recv()
	}
	require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
	require.Less(t, time.Since(began), standingSlack+time.Second, "cut when roster said it, and not at the token's end")
	te, ce = calls(good)
	for _, err := range []error{te, ce} {
		code, reason := reasonOf(err)
		require.Equal(t, codes.Unauthenticated, code)
		require.Equal(t, "SIGNED_OUT", reason)
	}
}

// A deployment that says nowhere signs nobody in from a command line, and
// says so rather than answering the console's page.
func TestADeploymentThatNamesNowhere(t *testing.T) {
	c := start(t)
	tenant, clusterBase := httpBases(t, c)
	for _, base := range []string{tenant, clusterBase} {
		resp, _ := get(t, http.DefaultClient, base+terminal.WayPath)
		require.Equal(t, http.StatusNotFound, resp.StatusCode, base)
	}
	_, _, err := atTerminal(t, c)("auth", "login", "--device")
	require.ErrorContains(t, err, "names nowhere to sign in")
	require.Equal(t, 6, pdcmd.ExitCode(err))
}

// A key that is a sign-in at a terminal and names no method is its person, on
// both APIs; any other that names none is nobody's list and allows nothing;
// and one that names methods is held to them, on the tenant API alone
// (§33.1). All of them end when their person signs out everywhere.
func TestASignInKeyIsItsPerson(t *testing.T) {
	c := start(t, func(c *cmd.Config) {
		c.Auth.Operators = identity.OperatorsConfig{Tenant: "acme", Ttl: standingTtl}
	})
	ctx := t.Context()
	admin, err := c.roster.Lookup(ctx, "acme", "admin")
	require.NoError(t, err)
	tconn, cconn := plainConn(t, c.running.TenantAddr), plainConn(t, c.running.ClusterAddr)
	onTenant := func(tok string) error {
		_, err := api.NewSetServiceClient(tconn).List(asBearer(ctx, tok), &api.SetListRequest{})
		return err
	}
	onCluster := func(tok string) error {
		_, err := api.NewNodeServiceClient(cconn).List(asBearer(ctx, tok), &api.NodeListRequest{})
		return err
	}

	whole := c.roster.Mint(t, admin.Id, true)
	require.NoError(t, onTenant(whole))
	require.NoError(t, onCluster(whole))
	empty := c.roster.Mint(t, admin.Id, false)
	require.Equal(t, codes.PermissionDenied, status.Code(onTenant(empty)))
	require.Equal(t, codes.Unauthenticated, status.Code(onCluster(empty)))
	narrowed := c.roster.Mint(t, admin.Id, true, api.SetService_List_FullMethodName, api.NodeService_List_FullMethodName)
	require.NoError(t, onTenant(narrowed))
	require.Equal(t, codes.Unauthenticated, status.Code(onCluster(narrowed)))

	require.NoError(t, c.roster.SignOutEverywhere(ctx, admin.Id))
	for _, tok := range []string{whole, narrowed} {
		require.Eventually(t, func() bool { return status.Code(onTenant(tok)) == codes.Unauthenticated }, standingTtl+standingSlack, 50*time.Millisecond)
	}
}

// Where there is no issuer a person signs in at roster's account app, which
// is also the road for a sign-in narrowed to some methods. `--allow read` is
// the basics, which whoever holds no more has as well, and it changes
// nothing.
func TestACommandLineSignsInAtTheAccountApp(t *testing.T) {
	e := rostertest.NewExternal(t, rostertest.App(testroster.App), rostertest.Allow(testroster.Allow...), rostertest.Serves(testroster.Everything))
	// At a deployment the account app has a name of the tenant's. Here it is a
	// port, and what stands in front of it says the name.
	account := e.Account(t)
	at, err := url.Parse(account.At)
	require.NoError(t, err)
	front := httptest.NewServer(&httputil.ReverseProxy{Transport: account.Http.Transport, Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(at) }})
	t.Cleanup(front.Close)
	// Not acme's administrator, whose password the roster's operator may not
	// write.
	boss := e.Person(t, e.Acme, "boss")
	e.Bind(t, e.Role(t, testroster.OperatorRole, testroster.Everything), boss, nil)

	c := start(t, func(c *cmd.Config) {
		c.Auth.Roster = identity.Config{Addr: e.Addr, Insecure: true, Key: e.TenantKey}
		c.Auth.Operators = identity.OperatorsConfig{Tenant: "acme", Ttl: standingTtl}
		c.Auth.Terminal = cmd.TerminalConfig{Account: front.URL}
	})
	shale := atTerminal(t, c)
	login := func(who pdid.Id, args ...string) string {
		t.Helper()
		out, errs, err := shale(append([]string{"auth", "login", "--no-wait", "--json"}, args...)...)
		require.Contains(t, []int{0, 7}, pdcmd.ExitCode(err), "%v %s", err, errs)
		var v struct{ Status, UserCode string }
		require.NoError(t, json.Unmarshal([]byte(out), &v), out)
		require.Equal(t, "pending", v.Status)
		account.Approve(t, v.UserCode, who)
		out, errs, err = shale("auth", "login", "--wait", "30")
		require.NoError(t, err, errs)
		return out
	}

	require.Contains(t, login(boss), "@acme/boss")
	_, _, err = shale("node", "ls")
	require.NoError(t, err, "the whole person, on the cluster API too")
	_, _, err = shale("set", "add", `{"tenant":{"alias":"acme"},"alias":"by-hand"}`)
	require.NoError(t, err)
	// Another deployment, as far as this machine knows, has a sign-in of its
	// own, and this one's is left as it is.
	tenant, elsewhere := httpBases(t, c)
	t.Setenv("SHALE_CLIENT_WEB", elsewhere)
	_, _, err = shale("auth", "status")
	require.ErrorContains(t, err, "not signed in")
	login(e.Kim)
	t.Setenv("SHALE_CLIENT_WEB", tenant)
	_, _, err = shale("node", "ls")
	require.NoError(t, err)
	out, _, err := shale("auth", "logout")
	require.NoError(t, err)
	require.Equal(t, "signed out\n", out)

	// Kim holds the basics and nothing else.
	e.Bind(t, e.Role(t, "viewer", core.BasicMethods()...), e.Kim, nil)
	login(e.Kim, "--allow", "read")
	out, _, err = shale("set", "ls")
	require.NoError(t, err, out)
	_, _, err = shale("set", "add", `{"tenant":{"alias":"acme"},"alias":"by-kim"}`)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	_, _, err = shale("node", "ls")
	require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
}
