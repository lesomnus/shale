package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lesomnus/mkot"
	"github.com/lesomnus/mkot/pretty"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"github.com/lesomnus/shale/cmd"
)

// Signing out takes what a password sign-in kept, on both APIs, and says so
// where there is nothing to take (§33.1).
func TestLogoutForgetsPasswordSessions(t *testing.T) {
	isolate(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	c := cmd.Config{}
	c.Client.Addr = "http://127.0.0.1:1"
	c.Client.ClusterAddr = "http://127.0.0.1:2"
	var files []string
	for _, cluster := range []bool{false, true} {
		p, err := sessionFile(apiAddr(&c, cluster))
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		require.NoError(t, os.WriteFile(p, []byte("x"), 0o600))
		files = append(files, p)
	}

	var out bytes.Buffer
	require.NoError(t, logout(context.Background(), &c, &out))
	for _, p := range files {
		require.NoFileExists(t, p)
	}
	require.Contains(t, out.String(), "signed out of http://127.0.0.1:1")
	require.Contains(t, out.String(), "signed out of http://127.0.0.1:2")

	out.Reset()
	require.NoError(t, logout(context.Background(), &c, &out))
	require.Equal(t, "not signed in\n", out.String())
}

// A variable the configuration names itself is read; one nothing names is
// still reported, which is how a mistyped one is found.
func TestUnreadVariablesAreThoseTheFileDoesNotName(t *testing.T) {
	isolate(t)
	t.Setenv("SHALE_ROSTER_ADDR", "roster.example.com:443")
	t.Setenv("SHALE_COMMENTED", "x")
	t.Setenv("SHALE_MISTYPED", "x")
	path := filepath.Join(t.TempDir(), "shale.yaml")
	require.NoError(t, os.WriteFile(path, []byte(
		"auth:\n  roster:\n    addr: ${env:SHALE_ROSTER_ADDR}\n# ${env:SHALE_COMMENTED}\n"), 0o600))

	var c cmd.Config
	var out bytes.Buffer
	x := Cmd(&c)
	x.Writer = &out
	x.ErrWriter = &out
	require.NoError(t, x.Run(context.Background(), []string{"--config", path, "config"}))
	require.Equal(t, "roster.example.com:443", c.Auth.Roster.Addr)
	require.NotContains(t, out.String(), "SHALE_ROSTER_ADDR"+unreadMark)
	require.Contains(t, out.String(), "SHALE_COMMENTED"+unreadMark)
	require.Contains(t, out.String(), "SHALE_MISTYPED"+unreadMark)
}

func TestEnvRefs(t *testing.T) {
	require.Equal(t, map[string]bool{"A": true, "B": true, "C": true},
		envRefs([]byte("x: ${env:A}\ny: \"https://${env:B:-localhost}:${env:C}\"\n  # ${env:D}\nz: $${env:E}\n")))
}

type kept struct {
	sdklog.Exporter
	records []sdklog.Record
}

func (k *kept) Export(_ context.Context, rs []sdklog.Record) error {
	for _, r := range rs {
		k.records = append(k.records, r.Clone())
	}

	return nil
}

func attrsOf(r sdklog.Record) map[string]string {
	out := map[string]string{}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		out[string(kv.Key)] = kv.Value.String()
		return true
	})

	return out
}

// The record of why a call was answered Internal is printed as itself, and
// not as a second line of the call; the line of the call is left as it is.
func TestTheCauseOfAnInternalErrorIsPrinted(t *testing.T) {
	k := &kept{}
	l := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(plainExporter{k, log.SeverityInfo}))).Logger("test")
	emit := func(sev log.Severity, attrs ...attribute.KeyValue) {
		var r log.Record
		r.SetSeverity(sev)
		r.AddAttributes(attrs...)
		l.Emit(context.Background(), r)
	}
	code := attribute.Int64("rpc.grpc.status_code", 13)
	peer := attribute.String("network.peer.address", "127.0.0.1:1")
	emit(log.SeverityError, code, peer, attribute.String("err", "no such table"))
	emit(log.SeverityError, code, peer, attribute.Int64("server.elapsed_ns", 1))
	emit(log.SeverityDebug, attribute.String("a", "b"))
	require.Len(t, k.records, 2)
	require.Equal(t, map[string]string{"peer": "127.0.0.1:1", "err": "no such table"}, attrsOf(k.records[0]))
	require.Contains(t, attrsOf(k.records[1]), "rpc.grpc.status_code")
}

func TestEveryPrettyExporterIsReadable(t *testing.T) {
	c := mkot.Config{}
	readable(&c)
	require.Equal(t, log.SeverityInfo, c.Exporters[prettyId].(prettyExporter).min)

	c = mkot.Config{Exporters: map[mkot.Id]mkot.ExporterConfig{prettyId: &pretty.ExporterConfig{}}}
	readable(&c)
	require.Zero(t, c.Exporters[prettyId].(prettyExporter).min)
}

func TestAnUnsignedDurationSaysHowToSignIt(t *testing.T) {
	_, err := parseWhen("24h", time.Now())
	require.ErrorContains(t, err, "+24h")
}
