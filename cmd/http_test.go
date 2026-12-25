package cmd

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/lesomnus/shale/server/core"
)

// The browsers' listener does not open where the CP has no certificate to
// serve it with: passwords are typed into it, and it answered in plaintext.
// The API's own listener refuses to start alike, unless `server.tls` gives
// it a certificate of its own, and then this one was left bare.
func TestHttpListenerDoesNotFallBackToPlaintext(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	c := Config{State: t.TempDir()}
	c.Server.Http.Addr = addr
	s := &Server{cfg: c, Deps: &core.Deps{}, httpAddrs: map[Surface]string{}}
	stop, err := s.serveHttp(context.Background(), SurfaceTenant, grpc.NewServer())
	if err == nil {
		defer stop()
		resp, err := http.Get("http://" + addr + "/")
		require.NoError(t, err)
		resp.Body.Close()
		t.Fatalf("served in plaintext: %s", resp.Status)
	}
	require.ErrorContains(t, err, "control plane certificate")

	// And holds nothing.
	l, err = net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, l.Close())
}

// A connection that never finishes its headers is ended.
func TestHttpListenerBoundsHeaders(t *testing.T) {
	require.Equal(t, 30*time.Second, newHttpServer(http.NotFoundHandler()).ReadHeaderTimeout)
}
