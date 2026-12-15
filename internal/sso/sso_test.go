package sso_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/sso"
)

// Outside development each listener's origin is named: the issuer compares
// the callback with it exactly, and the `Host` a request arrives with is
// whatever a proxy in front made of it.
func TestOriginsAreNamedOutsideDevelopment(t *testing.T) {
	c := sso.Config{Issuer: "https://sso.example", ClientId: "shale", ClientSecret: "s3cret"}
	require.ErrorContains(t, c.Check(false), "auth.oidc.tenant_origin")
	require.NoError(t, c.Check(true))
	c.TenantOrigin, c.ClusterOrigin = "https://shale.example", "https://ops.shale.example"
	require.NoError(t, c.Check(false))
	c.ClusterOrigin = "ops.shale.example"
	require.ErrorContains(t, c.Check(false), "auth.oidc.cluster_origin")

	require.ErrorContains(t, sso.Config{Issuer: "https://sso.example", ClientId: "shale"}.Check(true), "auth.oidc.client_secret")
	require.NoError(t, sso.Config{}.Check(false), "no issuer, nothing to check")
}

// The secret is written as `auth.roster.keys` is -- `env:NAME`, `file:PATH`
// or itself -- and a page's sign-in reads it as payday's configuration does.
func TestTheSecretIsAReference(t *testing.T) {
	file := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(file, []byte("from-a-file\n"), 0o600))
	t.Setenv("SHALE_TEST_OIDC_SECRET", "from-the-env")
	for in, want := range map[string]string{"itself": "itself", "env:SHALE_TEST_OIDC_SECRET": "from-the-env", "file:" + file: "from-a-file"} {
		p, err := sso.Config{Issuer: "https://sso.example", ClientId: "shale", ClientSecret: in}.Page("https://shale.example", "/")
		require.NoError(t, err, in)
		v, err := p.ClientSecret.Value()
		require.NoError(t, err, in)
		require.Equal(t, want, v, in)
		require.Equal(t, "/oidc", p.Path)
		require.Equal(t, []string{"openid", "profile", "email"}, p.Scopes)
	}
	_, err := sso.Config{ClientSecret: "env:SHALE_TEST_OIDC_UNSET"}.Page("https://shale.example", "/")
	require.ErrorContains(t, err, "SHALE_TEST_OIDC_UNSET")
}

// In development a listener is its own origin, on loopback when it is bound
// to every address.
func TestDevOrigin(t *testing.T) {
	require.Equal(t, "http://127.0.0.1:7402", sso.DevOrigin("0.0.0.0:7402"))
	require.Equal(t, "http://127.0.0.1:7402", sso.DevOrigin(":7402"))
	require.Equal(t, "http://[::1]:7403", sso.DevOrigin("[::1]:7403"))
	require.Equal(t, "http://127.0.0.1:7403", sso.DevOrigin("[::]:7403"))
}

// The CLI's client by its earlier name.
func TestCliClient(t *testing.T) {
	require.Equal(t, "shale-cli", sso.Config{DeviceClientId: "shale-cli"}.Cli())
	require.Equal(t, "cli", sso.Config{DeviceClientId: "shale-cli", CliClientId: "cli"}.Cli())
}
