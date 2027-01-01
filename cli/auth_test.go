package cli

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"

	"github.com/lesomnus/payday/pdcmd"

	"github.com/lesomnus/shale/cmd"
)

// A person signs in at the tenant API's HTTP listener, beside its API or
// where `client.web` says, and at the cluster API's where that is the one
// address given.
func TestWhereACommandLineSignsIn(t *testing.T) {
	for want, v := range map[string]cmd.ClientConfig{
		"https://127.0.0.1:7402":           {},
		"https://shale.example.com:30402":  {Addr: "https://shale.example.com:30400", ClusterAddr: "https://shale.example.com:30401"},
		"https://shale.example.com:7402":   {Addr: "shale.example.com"},
		"http://127.0.0.1:7402":            {Addr: "http://127.0.0.1:7400"},
		"https://shale.example.com":        {Addr: "https://cp.example.com:7400", Web: "https://shale.example.com/", ClusterWeb: "https://ops.example.com"},
		"https://cp.example.com:7403":      {ClusterAddr: "https://cp.example.com:7401"},
		"https://ops.shale.example.com":    {ClusterAddr: "https://cp.example.com:7401", ClusterWeb: "https://ops.shale.example.com"},
		"https://[2001:db8::1]:7402":       {Addr: "https://[2001:db8::1]:7400"},
		"https://tenant.example.com:12345": {Addr: "https://tenant.example.com:12343"},
	} {
		c := &cmd.Config{Client: v}
		got, err := webBase(c, clusterOnly(c))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err := webBase(&cmd.Config{Client: cmd.ClientConfig{Web: "shale.example.com"}}, false)
	require.ErrorContains(t, err, "not a URL")
}

// Being signed in to one deployment is not being signed out of another: each
// has a file of its own for a sign-in and for a token.
func TestEachDeploymentHasASignInOfItsOwn(t *testing.T) {
	isolate(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	at := func(addr string) *cmd.Config { return &cmd.Config{Client: cmd.ClientConfig{Addr: addr}} }
	one, err := authOf(at("https://one.example.com:7400"))
	require.NoError(t, err)
	two, err := authOf(at("https://two.example.com:7400"))
	require.NoError(t, err)
	require.NotEqual(t, one.TokenFile, two.TokenFile)

	require.NoError(t, one.Login().KeepToken(context.Background(), "rt_fixture-one"))
	from, err := two.Login().Source()
	require.NoError(t, err)
	require.Equal(t, pdcmd.SourceSignIn, from)
	from, err = one.Login().Source()
	require.NoError(t, err)
	require.Equal(t, pdcmd.SourceToken, from)
	st, err := os.Stat(one.TokenFile)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), st.Mode().Perm())
}

// A process with no home directory keeps nothing, and is sent as the
// variable's.
func TestATokenNeedsNoHome(t *testing.T) {
	isolate(t)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("HOME", "")
	t.Setenv("SHALE_TOKEN", "rt_fixture-key")
	a, err := authOf(&cmd.Config{})
	require.NoError(t, err)
	v, err := a.Login().Token(context.Background())
	require.NoError(t, err)
	require.Equal(t, "rt_fixture-key", v)
}

// A person's credential is sent over TLS, or in plaintext to this machine
// alone.
func TestACredentialIsNotSentInPlaintext(t *testing.T) {
	isolate(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("SHALE_TOKEN", "rt_fixture-key")
	for _, v := range []struct {
		addr, web string
		ok        bool
	}{
		{"http://127.0.0.1:7400", "", true},
		{"http://localhost:7400", "", true},
		{"http://192.0.2.1:7400", "", false},
		{"http://shale.example.com", "", false},
		{"http://shale.example.com", "https://shale.example.com", false},
	} {
		conn, err := dial(&cmd.Config{Client: cmd.ClientConfig{Addr: v.addr, Web: v.web}}, v.addr)
		if !v.ok {
			require.ErrorContains(t, err, "https; http is taken for this machine alone", v)
			continue
		}
		require.NoError(t, err, v)
		conn.Close()
	}
	// The plain header names somebody and proves nothing, and is taken by
	// development mode alone.
	conn, err := dial(&cmd.Config{Client: cmd.ClientConfig{As: "@acme/admin"}}, "http://192.0.2.1:7400")
	require.NoError(t, err)
	conn.Close()

	var cred credentials.PerRPCCredentials = (&pdcmd.Login{}).Credentials()
	require.True(t, cred.RequireTransportSecurity(), "elsewhere gRPC holds it to TLS")
}

// Nobody signed in is said by every command as `shale auth status` says it,
// and exits as a refusal does.
func TestNobodySignedInIsSaid(t *testing.T) {
	isolate(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	var c cmd.Config
	file := "client:\n  addr: " + newDocCli(t).addr + "\n"
	for _, args := range [][]string{{"auth", "status"}, {"set", "ls"}} {
		_, err := run(t, &c, file, args...)
		require.ErrorContains(t, err, "not signed in", args)
		require.Equal(t, 4, pdcmd.ExitCode(err), args)
	}
	es, err := filepath.Glob(filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "shale", "*"))
	require.NoError(t, err)
	require.Empty(t, es)
}
