package cmd

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/roster/rstr"
	"github.com/lesomnus/roster/terminal"

	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/sso"
	"github.com/lesomnus/shale/internal/testroster"
	"github.com/lesomnus/shale/server/core"
)

// Where a person signs in from a command line (`auth.terminal`): nowhere
// unless it is said, at the issuer with a client of the command line's own,
// at roster's account app for Shale, or at either; and a configuration that
// would take another's token is refused.
func TestTheWayOfACommandLine(t *testing.T) {
	base := AuthConfig{
		Oidc:       sso.Config{Issuer: "https://issuer.example", ClientId: "shale"},
		Delegation: DelegationConfig{Clients: map[string]string{"portal-client": "portal"}},
	}
	issuer := TerminalConfig{ClientId: "shale-cli", Audience: "urn:test:api:shale", Scopes: []string{"openid", "offline_access"}}
	with := func(v TerminalConfig) AuthConfig {
		a := base
		a.Terminal = v
		return a
	}

	w, err := base.way()
	require.NoError(t, err)
	require.Equal(t, terminal.Way{}, w, "an issuer alone is the browser's")
	w, err = with(issuer).way()
	require.NoError(t, err)
	require.Equal(t, terminal.Way{Issuer: "https://issuer.example", ClientId: "shale-cli", Audience: "urn:test:api:shale", Scopes: issuer.Scopes}, w)
	w, err = AuthConfig{Terminal: TerminalConfig{Account: "https://account.example.com"}}.way()
	require.NoError(t, err)
	require.Equal(t, terminal.Way{Account: "https://account.example.com", App: identity.Agent}, w, "with no issuer")

	for name, v := range map[string]TerminalConfig{
		"no audience":                        {ClientId: "shale-cli"},
		"no client":                          {Audience: "urn:test:api:shale"},
		"the console's client":               {ClientId: "shale", Audience: "urn:test:api:shale"},
		"an app's client":                    {ClientId: "portal-client", Audience: "urn:test:api:shale"},
		"an API called what the console is":  {ClientId: "shale-cli", Audience: "shale"},
		"an API called what an app is":       {ClientId: "shale-cli", Audience: "portal-client"},
		"an account app anybody can read":    {Account: "http://account.example.com"},
		"an API called what the terminal is": {ClientId: "shale-cli", Audience: "shale-cli"},
	} {
		_, err := with(v).way()
		require.ErrorContains(t, err, "auth.terminal", name)
	}
	_, err = AuthConfig{Terminal: issuer}.way()
	require.ErrorContains(t, err, "issuer", "nobody to sign in at")
	a := with(issuer)
	a.Roster.None = true
	_, err = a.way()
	require.ErrorContains(t, err, "no identity store")
}

// The cluster API takes a whole sign-in and nothing narrower.
func TestTheClusterApiTakesAWholeSignIn(t *testing.T) {
	for name, c := range map[string]struct {
		id auth.Identity
		ok bool
	}{
		"whole":                     {auth.Identity{Id: "x", Grant: frame.Whole()}, true},
		"some methods":              {auth.Identity{Id: "x", Grant: frame.Whole().To("/shale.NodeService/List")}, false},
		"no method":                 {auth.Identity{Id: "x"}, false},
		"whole and a list narrower": {auth.Identity{Id: "x", Grant: frame.Whole(), Scope: "a-list"}, false},
	} {
		id, err := whole(auth.HandlerFunc(func(context.Context) (auth.Identity, error) { return c.id, nil })).Handle(t.Context())
		if c.ok {
			require.NoError(t, err, name)
			require.Equal(t, c.id, id, name)
			continue
		}
		require.ErrorIs(t, err, errNarrowed, name)
	}
	_, err := whole(auth.HandlerFunc(func(context.Context) (auth.Identity, error) { return auth.Identity{}, auth.ErrNoCredential })).Handle(t.Context())
	require.ErrorIs(t, err, auth.ErrNoCredential, "the next handler's turn")
}

// Where no password is taken here and a command line is sent to roster's
// account app, which takes one of a tenant's people, a start says of which
// tenants.
func TestAPasswordTakenAtTheAccountAppIsSaid(t *testing.T) {
	r := testroster.New(t, "globex")
	store, err := identity.Open(identity.Config{Addr: r.Addr, Insecure: true, Key: r.Key}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	said := func(a AuthConfig) string {
		var b bytes.Buffer
		s := &Server{cfg: Config{Auth: a}, Identity: store, Deps: &core.Deps{Log: slog.New(slog.NewTextHandler(&b, nil))}}
		s.terminal = terminal.Way{Account: a.Terminal.Account, App: identity.Agent}
		s.checkPasswords(t.Context())
		return b.String()
	}
	at := TerminalConfig{Account: "https://account.example.com"}

	require.Empty(t, said(AuthConfig{Terminal: at}), "a password is taken here too")
	require.Empty(t, said(AuthConfig{SsoOnly: true}), "nobody is sent there")
	globex := rstr.TenantRef_builder{Alias: z.Ptr("globex")}.Build()
	v, err := r.Server.Ungated.Tenant().Get(t.Context(), rstr.TenantGetRequest_builder{Ref: globex}.Build())
	require.NoError(t, err)
	_, err = r.Server.Ungated.Tenant().Patch(t.Context(), rstr.TenantPatchRequest_builder{
		Ref: globex, DateUpdated: v.GetDateUpdated(),
		Config: rstr.TenantConfig_builder{Password: z.Ptr(false)}.Build(),
	}.Build())
	require.NoError(t, err)
	out := said(AuthConfig{SsoOnly: true, Terminal: at})
	require.Equal(t, 2, strings.Count(out, "takes no password here"), out)
	require.Contains(t, out, "tenant=acme")
	require.NotContains(t, out, "tenant=globex")
}
