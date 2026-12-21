package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/k8s"
	"github.com/lesomnus/shale/internal/k8s/k8stest"
	"github.com/lesomnus/shale/internal/testroster"
)

// initIn runs `shale init` with args against a fake API server, as the
// init Job does (§34.5): the state directory is scratch, and roster is a
// deployment of its own, which auth.roster names.
func initIn(t *testing.T, f *k8stest.Server, args ...string) (*cmd.Config, string, error) {
	t.Helper()
	if f != nil {
		prev := inCluster
		inCluster = func() (*k8s.Client, bool) { return f.Client(), true }
		t.Cleanup(func() { inCluster = prev })
	}
	c := &cmd.Config{}
	ApplyDev(c, t.TempDir())
	r := testroster.New(t)
	c.Auth.Roster = identity.Config{Addr: r.Addr, Insecure: true, Key: r.Key}

	var out bytes.Buffer
	x := NewCmdInit(c)
	x.Writer = &out
	x.ErrWriter = &out
	err := x.Run(context.Background(), args)

	return c, out.String(), err
}

// TestInitK8sSecret is the state in a Secret of its own (§34.5): the KEK,
// the CA and the CP certificate, and nothing of anybody's, since nobody is
// made -- people are roster's. Run again it does nothing: the Secret is
// what "initialized" means.
func TestInitK8sSecret(t *testing.T) {
	f := k8stest.New(t)
	_, out, err := initIn(t, f, "--k8s-secret", "shale-control")
	require.NoError(t, err, out)

	state, ok := f.Get("shale-control")
	require.True(t, ok)
	for _, name := range []string{"kek", cmd.CaCertFile, cmd.CaKeyFile, cmd.CpCertFile, cmd.CpKeyFile} {
		require.Contains(t, state.Data, name)
	}
	require.Len(t, state.Data, 5)
	require.Regexp(t, `(?m)^ca          \S+$`, out)
	require.Regexp(t, `(?m)^signing key \S+$`, out)
	require.Contains(t, out, "the tenants this deployment serves are @acme @cluster")
	require.Contains(t, out, "nobody was made at roster")
	require.NotContains(t, out, "password")

	_, out, err = initIn(t, f, "--if-needed", "--k8s-secret", "shale-control")
	require.NoError(t, err)
	require.Contains(t, out, "already initialized")
	require.Equal(t, 1, f.Posts("shale-control"))
}

// TestInitK8sSecretThere is one left from before: refused without
// --if-needed, and nothing made.
func TestInitK8sSecretThere(t *testing.T) {
	f := k8stest.New(t)
	f.Put(k8stest.Secret{Name: "shale-control", Data: map[string][]byte{"kek": []byte("old")}})

	c, _, err := initIn(t, f, "--k8s-secret", "shale-control")
	require.Error(t, err)
	require.Contains(t, err.Error(), "already exists")
	_, err = os.Stat(filepath.Join(c.StateDir("control"), "kek"))
	require.ErrorIs(t, err, os.ErrNotExist, "nothing made")
}

// TestInitOutsideACluster is init with the state where it runs: nothing
// printed of anybody's, and how development mode is called.
func TestInitOutsideACluster(t *testing.T) {
	_, out, err := initIn(t, nil)
	require.NoError(t, err, out)
	require.NotContains(t, out, "secret")
	require.NotContains(t, out, "password")
	require.Contains(t, out, "nobody was made at roster")
	require.Contains(t, out, "development mode: call as @tenant/alias")
}
