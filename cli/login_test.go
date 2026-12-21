package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/cmd"
)

func TestSessionCookie(t *testing.T) {
	// The server names the cookie (§40.1); the CLI takes what it is given.
	for _, name := range []string{"__Host-shale_tenant", "shale_cluster", "__Host-pd_session", "pd_session"} {
		ck := sessionCookie([]*http.Cookie{{Name: "other", Value: "1"}, {Name: name, Value: "v"}})
		require.NotNil(t, ck, name)
		require.Equal(t, name, ck.Name)
	}
	// One cookie of any name is the session; a cleared one is not.
	require.Equal(t, "x", sessionCookie([]*http.Cookie{{Name: "x", Value: "v"}}).Name)
	require.Nil(t, sessionCookie([]*http.Cookie{{Name: "x", Value: ""}}))
	require.Nil(t, sessionCookie(nil))
}

// A kept session is its owner's alone, whatever was at its path before: a
// file another user could read is replaced by one only its owner reads,
// in a directory only its owner opens, and never seen half-written.
func TestAKeptSessionIsItsOwnersAlone(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	const addr = "shale.example:7400"
	p, err := sessionFile(addr)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(t, os.Chmod(filepath.Dir(p), 0o755))
	require.NoError(t, os.WriteFile(p, []byte("an older session\n"), 0o644))
	require.NoError(t, os.Chmod(p, 0o644))

	require.NoError(t, keepSession(addr, "__Host-shale_tenant=v"))
	info, err := os.Stat(p)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "the file")
	dir, err := os.Stat(filepath.Dir(p))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), dir.Mode().Perm(), "the directory")
	require.Equal(t, "__Host-shale_tenant=v", savedSession(addr))

	// Nothing is left beside it.
	es, err := os.ReadDir(filepath.Dir(p))
	require.NoError(t, err)
	require.Len(t, es, 1)
}

// A listener the CLI asks is given a deadline, and a size its answer is
// read to: one that does not answer, or answers without end, is an error
// rather than a CLI that hangs or grows.
func TestTheCliHoldsAListenerToADeadlineAndASize(t *testing.T) {
	stop := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	}))
	defer slow.Close()
	defer close(stop)
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusUnauthorized)
		}
		_, _ = w.Write([]byte(`{"password": true, "issuer": "`))
		_, _ = w.Write(bytes.Repeat([]byte("x"), 1<<20))
		_, _ = w.Write([]byte(`"}`))
	}))
	defer big.Close()

	defer func(v time.Duration) { webTimeout = v }(webTimeout)
	webTimeout = 300 * time.Millisecond
	ctx := context.Background()

	c := &cmd.Config{}
	c.Client.Web = slow.URL
	within := func(call func() error) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- call() }()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the CLI is still waiting")
			return nil
		}
	}
	err := within(func() error { _, err := waysOf(ctx, c, "127.0.0.1:7400", false); return err })
	require.Error(t, err, "no answer")
	err = within(func() error {
		_, err := postForSession(ctx, c, "127.0.0.1:7400", false, "/session", []byte("{}"))
		return err
	})
	require.Error(t, err, "no answer")

	c.Client.Web = big.URL
	_, err = waysOf(ctx, c, "127.0.0.1:7400", false)
	require.Error(t, err, "an answer larger than one is")
	_, err = postForSession(ctx, c, "127.0.0.1:7400", false, "/session", []byte("{}"))
	require.Error(t, err, "refused")
	require.Less(t, len(err.Error()), int(webLimit)+1<<10, "read to the size an answer is, no further")
}

// `shale login --sso` names nobody: the issuer says who signs in, so the
// command line does not ask for WHO (a deployment's docs say it so). A
// password sign-in with nobody named, and no client.as, is still asked who.
func TestLoginSsoNamesNobody(t *testing.T) {
	isolate(t)
	var c cmd.Config
	_, err := run(t, &c, "client:\n  web: http://127.0.0.1:1\n  cluster_web: http://127.0.0.1:1\n", "login", "--sso", "--device")
	require.Error(t, err, "nothing answers there")
	require.NotContains(t, err.Error(), "WHO")

	_, err = run(t, &c, "", "login", "--password", "x")
	require.ErrorContains(t, err, "say who")
}
