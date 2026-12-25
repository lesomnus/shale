package hostagent

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/pki"
)

// adoptsAnybody is a control plane that adopts whoever joins, with a CA of
// its own.
type adoptsAnybody struct {
	api.UnimplementedNodeServiceServer
	ca *pki.CA
}

func (s adoptsAnybody) Join(_ context.Context, req *api.NodeJoinRequest) (*api.NodeJoinResponse, error) {
	id := pdid.New(31)
	cert, err := s.ca.IssueHost(req.GetHost().GetCsr(), id, pki.Names{}, time.Now())
	if err != nil {
		return nil, err
	}

	return api.NodeJoinResponse_builder{Answer: api.JoinAnswer_builder{
		State: api.HostState_HOST_STATE_ADOPTED, Id: id.Bytes(),
		Certificate: pki.EncodeCerts(cert), CaBundle: s.ca.Bundle(),
	}.Build()}.Build(), nil
}

// A CA's certificate is public: every handshake of the control plane shows
// it. So a first contact believes the CA it pins, or `ca_hash` names, only
// where that CA issued what the peer holds the key of (§33.4). Without it
// anybody on the way presents a key of their own with the real CA behind it,
// passes the check, and adopts the host under a CA of theirs.
func TestFirstContactIsIssuedByTheCAItPins(t *testing.T) {
	now := time.Now()
	real, err := pki.NewCA("shale", now)
	require.NoError(t, err)
	theirs, err := pki.NewCA("shale", now)
	require.NoError(t, err)

	names := pki.Names{IPs: []net.IP{net.ParseIP("127.0.0.1")}}
	for _, c := range []struct {
		desc   string
		issuer *pki.CA
		names  pki.Names
		hash   string
		ok     bool
	}{
		{"the control plane, checked", real, names, pki.Fingerprint(real.Cert), true},
		{"the control plane, pinned", real, names, "", true},
		{"a key of theirs before the real CA, checked", theirs, names, pki.Fingerprint(real.Cert), false},
		{"a key of theirs before the real CA, pinned", theirs, names, "", false},
		{"another host of the real CA", real, pki.Names{DNS: []string{"node.example.com"}}, pki.Fingerprint(real.Cert), false},
	} {
		t.Run(c.desc, func(t *testing.T) {
			x := require.New(t)
			key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			x.NoError(err)
			leaf, err := c.issuer.IssueServer(&key.PublicKey, pki.CpName, c.names, time.Hour, now)
			x.NoError(err)
			l, err := net.Listen("tcp", "127.0.0.1:0")
			x.NoError(err)
			g := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
				MinVersion:   tls.VersionTLS12,
				Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Raw, real.Cert.Raw}, PrivateKey: key}},
			})))
			api.RegisterNodeServiceServer(g, adoptsAnybody{ca: c.issuer})
			go g.Serve(l)
			t.Cleanup(g.Stop)

			a := &Agent{Store: pki.Store{Dir: t.TempDir()}, Cp: "https://" + l.Addr().String(), CaHash: c.hash, JoinEvery: 10 * time.Millisecond, Log: slog.New(slog.DiscardHandler)}
			x.NoError(a.Init())
			ctx, done := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer done()
			_, err = a.Join(ctx, func(ctx context.Context, conn *grpc.ClientConn, hj *api.HostJoin) (Answer, error) {
				v, err := api.NewNodeServiceClient(conn).Join(ctx, api.NodeJoinRequest_builder{Host: hj}.Build())
				if err != nil {
					return Answer{}, err
				}

				return Answer{JoinAnswer: v.GetAnswer()}, nil
			})
			bundle, berr := a.Store.Bundle()
			x.NoError(berr)
			if c.ok {
				x.NoError(err)
				x.NotEmpty(bundle)
				return
			}
			x.Error(err, "the host was adopted by whoever answered")
			x.Empty(bundle, "nothing is pinned")
		})
	}
}
