package cli

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/k8s"
	"github.com/lesomnus/shale/internal/k8s/k8stest"
	"github.com/lesomnus/shale/internal/testroster"
	"github.com/lesomnus/shale/server/core"
)

// initWith runs `shale init` with args over a configuration.
func initWith(c *cmd.Config, args ...string) (string, error) {
	var out bytes.Buffer
	x := NewCmdInit(c)
	x.Writer = &out
	x.ErrWriter = &out
	err := x.Run(context.Background(), args)

	return out.String(), err
}

// devIn is development mode's configuration in dir, which reaches r, and no
// roster when r is nil.
func devIn(dir string, r *testroster.Roster) *cmd.Config {
	c := &cmd.Config{}
	ApplyDev(c, dir)
	c.Server.Addr, c.Cluster.Addr = "127.0.0.1:0", "127.0.0.1:0"
	c.Server.Http.Addr, c.Cluster.Http.Addr = "127.0.0.1:0", "127.0.0.1:0"
	if r != nil {
		c.Auth.Roster = identity.Config{Addr: r.Addr, Insecure: true, Key: r.Key}
	}

	return c
}

func controlDir(t *testing.T, c *cmd.Config) []string {
	t.Helper()
	vs, err := os.ReadDir(c.StateDir("control"))
	if err != nil {
		require.ErrorIs(t, err, os.ErrNotExist)
		return nil
	}
	var out []string
	for _, v := range vs {
		if !strings.HasPrefix(v.Name(), "shale.db") {
			out = append(out, v.Name())
		}
	}

	return out
}

// served runs `serve` long enough to say whether it starts.
func served(t *testing.T, c *cmd.Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := serveControlPlane(ctx, c, []cmd.Surface{cmd.SurfaceTenant, cmd.SurfaceCluster}, true)
	if ctx.Err() != nil {
		return nil
	}

	return err
}

func signingKeys(t *testing.T, c *cmd.Config) []string {
	t.Helper()
	s, err := cmd.Build(context.Background(), *c)
	require.NoError(t, err)
	defer s.Close()
	vs, err := s.Ent.SigningKey.Query().All(context.Background())
	require.NoError(t, err)
	var out []string
	for _, v := range vs {
		out = append(out, v.Alias)
	}

	return out
}

// An init that fails on its configuration, its database or its roster has
// made none of what says a deployment is there, and one run with that
// mended makes all of it.
func TestInitFailsBeforeItMakesAnything(t *testing.T) {
	r := testroster.New(t)
	for name, tc := range map[string]struct {
		spoil func(c *cmd.Config)
		says  string
	}{
		"no roster":     {func(c *cmd.Config) { c.Auth.Roster = identity.Config{} }, "roster"},
		"a wrong key":   {func(c *cmd.Config) { c.Auth.Roster.Key = "nonsense" }, ""},
		"no database":   {func(c *cmd.Config) { c.Db.Driver, c.Db.Dsn = "pgx", "postgres://u:p@127.0.0.1:1/x?connect_timeout=2" }, "database"},
		"a bad setting": {func(c *cmd.Config) { c.Db.Driver = "oracle" }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			c := devIn(dir, r)
			tc.spoil(c)
			_, err := initWith(c, "--if-needed")
			require.Error(t, err)
			require.ErrorContains(t, err, tc.says)
			require.Empty(t, controlDir(t, c))

			c = devIn(dir, r)
			require.Error(t, served(t, c), "nothing to serve")
			out, err := initWith(c, "--if-needed")
			require.NoError(t, err, out)
			require.NotContains(t, out, "already initialized")
			require.NoError(t, served(t, c))
		})
	}
}

// Whatever an init that was cut short left behind, running it again makes
// the rest, and keeps what there is of it. `serve` refuses until then.
func TestInitIsResumed(t *testing.T) {
	r := testroster.New(t)
	for name, tc := range map[string]struct {
		lost []string
		key  bool // The signing key is lost too.
		ca   bool // The CA is another one after.
	}{
		"no signing key":     {key: true},
		"after the CP cert":  {lost: []string{core.KekFile}, key: true},
		"after the CA":       {lost: []string{core.KekFile, cmd.CpCertFile, cmd.CpKeyFile}, key: true},
		"after the CA's key": {lost: []string{core.KekFile, cmd.CpCertFile, cmd.CpKeyFile, cmd.CaCertFile}, key: true, ca: true},
		"no CP certificate":  {lost: []string{cmd.CpCertFile}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c := devIn(t.TempDir(), r)
			require.NoError(t, Init(ctx, c, io.Discard))
			dir := c.StateDir("control")
			ca, err := os.ReadFile(filepath.Join(dir, cmd.CaCertFile))
			require.NoError(t, err)
			for _, v := range tc.lost {
				require.NoError(t, os.Remove(filepath.Join(dir, v)))
			}
			if tc.key {
				s, err := cmd.Build(ctx, *c)
				require.NoError(t, err)
				_, err = s.Ent.SigningKey.Delete().Exec(ctx)
				require.NoError(t, err)
				s.Close()
				require.ErrorContains(t, served(t, c), "shale init")
			}

			out, err := initWith(c, "--if-needed")
			require.NoError(t, err, out)
			require.Contains(t, out, "resumed")
			require.Len(t, signingKeys(t, c), 1)
			now, err := os.ReadFile(filepath.Join(dir, cmd.CaCertFile))
			require.NoError(t, err)
			require.Equal(t, tc.ca, !bytes.Equal(ca, now))
			require.NoError(t, served(t, c))

			out, err = initWith(c, "--if-needed")
			require.NoError(t, err)
			require.Contains(t, out, "already initialized")
			_, err = initWith(c)
			require.ErrorContains(t, err, "already initialized")
			require.Len(t, signingKeys(t, c), 1, "and made nothing")
		})
	}
}

// A CA lost from a deployment that was whole is not replaced: its hosts
// trust that one. Nor is a KEK the database's keys are sealed under.
func TestInitDoesNotReplaceWhatWasLost(t *testing.T) {
	r := testroster.New(t)
	c := devIn(t.TempDir(), r)
	require.NoError(t, Init(context.Background(), c, io.Discard))
	dir := c.StateDir("control")
	pem, err := os.ReadFile(filepath.Join(dir, cmd.CaCertFile))
	require.NoError(t, err)
	require.NoError(t, os.Remove(filepath.Join(dir, cmd.CaCertFile)))
	_, err = initWith(c, "--if-needed")
	require.ErrorContains(t, err, "backup")
	require.NoError(t, os.WriteFile(filepath.Join(dir, cmd.CaCertFile), pem, 0o644))

	require.NoError(t, os.Remove(filepath.Join(dir, core.KekFile)))
	_, err = core.NewKek(dir)
	require.NoError(t, err)
	_, err = initWith(c, "--if-needed")
	require.ErrorContains(t, err, "sealed under another KEK")
}

// The Secret is there and the database has no signing key: the Job makes
// it, under the Secret's KEK, and writes no Secret.
func TestInitK8sCompletesTheDatabase(t *testing.T) {
	f := k8stest.New(t)
	prev := inCluster
	inCluster = func() (*k8s.Client, bool) { return f.Client(), true }
	t.Cleanup(func() { inCluster = prev })
	c := devIn(t.TempDir(), testroster.New(t))
	// The state directory is scratch each time; the database is not.
	c.Db.Dsn = "file:" + filepath.Join(t.TempDir(), "shale.db") + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	out, err := initWith(c, "--k8s-secret", "shale-control")
	require.NoError(t, err, out)
	s, err := cmd.Build(context.Background(), *c)
	require.NoError(t, err)
	_, err = s.Ent.SigningKey.Delete().Exec(context.Background())
	require.NoError(t, err)
	s.Close()

	out, err = initWith(c, "--if-needed", "--k8s-secret", "shale-control")
	require.NoError(t, err, out)
	require.Len(t, signingKeys(t, c), 1)
	require.Equal(t, 1, f.Posts("shale-control"))
	state, ok := f.Get("shale-control")
	require.True(t, ok)
	require.NoError(t, unpack(c.StateDir("control"), state.Data))
	require.NoError(t, served(t, c), "signed under the KEK in the Secret")
}

// With roster not there yet, init makes the deployment and says so, and
// serve waits for roster instead of ending.
func TestServeWaitsForRoster(t *testing.T) {
	r := testroster.New(t)
	c := devIn(t.TempDir(), r)
	real := c.Auth.Roster.Addr
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	c.Auth.Roster.Addr = l.Addr().String()
	require.NoError(t, l.Close())

	out, err := initWith(c)
	require.NoError(t, err, out)
	require.Contains(t, out, "waits for it")
	require.NoError(t, served(t, c), "it waits")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := cmd.Build(ctx, *c)
	require.NoError(t, err)
	defer s.Close()
	done := make(chan error, 1)
	go func() { done <- s.Prepare(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("it did not wait: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	front, err := net.Listen("tcp", c.Auth.Roster.Addr)
	require.NoError(t, err)
	defer front.Close()
	go func() {
		for {
			a, err := front.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", real)
			if err != nil {
				a.Close()
				return
			}
			go func() { io.Copy(a, b); a.Close() }()
			go func() { io.Copy(b, a); b.Close() }()
		}
	}()
	require.NoError(t, <-done)
	require.False(t, s.ClusterTenant.IsZero())
}

// What a roster answers is no reason to wait.
func TestRosterAway(t *testing.T) {
	require.True(t, cmd.RosterAway(status.Error(codes.Unavailable, "x")))
	require.False(t, cmd.RosterAway(status.Error(codes.Unauthenticated, "x")))
	require.False(t, cmd.RosterAway(status.Error(codes.PermissionDenied, "x")))
	require.False(t, cmd.RosterAway(nil))
}
