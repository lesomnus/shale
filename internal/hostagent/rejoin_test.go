package hostagent

import (
	"bytes"
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/hostid"
	"github.com/lesomnus/shale/internal/pki"
)

// controlPlane serves Join over TLS under a certificate of ca's for
// 127.0.0.1.
func controlPlane(t *testing.T, ca *pki.CA, s api.NodeServiceServer) string {
	t.Helper()
	k, err := pki.Store{Dir: t.TempDir()}.Key()
	require.NoError(t, err)
	leaf, err := ca.IssueServer(&k.Key.PublicKey, pki.CpName, pki.Names{IPs: []net.IP{net.ParseIP("127.0.0.1")}}, time.Hour, time.Now())
	require.NoError(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	kb, err := pki.EncodeKey(k.Key)
	require.NoError(t, err)
	cert, err := tls.X509KeyPair(pki.EncodeCerts(leaf, ca.Cert), kb)
	require.NoError(t, err)
	g := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	api.RegisterNodeServiceServer(g, s)
	go g.Serve(l)
	t.Cleanup(g.Stop)

	return "https://" + l.Addr().String()
}

func nodeJoin(ctx context.Context, conn *grpc.ClientConn, hj *api.HostJoin) (Answer, error) {
	v, err := api.NewNodeServiceClient(conn).Join(ctx, api.NodeJoinRequest_builder{Host: hj}.Build())
	if err != nil {
		return Answer{}, err
	}

	return Answer{JoinAnswer: v.GetAnswer()}, nil
}

// remembers adopts who joins, and writes down what they joined with. The key
// `known` is of is handed that certificate back, as a CP does with a row.
type remembers struct {
	adoptsAnybody
	known *api.JoinAnswer
	key   string
	mu    sync.Mutex
	seen  []*api.HostJoin
}

func (s *remembers) Join(ctx context.Context, req *api.NodeJoinRequest) (*api.NodeJoinResponse, error) {
	s.mu.Lock()
	s.seen = append(s.seen, req.GetHost())
	s.mu.Unlock()
	if s.known != nil && s.key == req.GetHost().GetKeyFingerprint() {
		return api.NodeJoinResponse_builder{Answer: s.known}.Build(), nil
	}

	return s.adoptsAnybody.Join(ctx, req)
}

// The rule: three heartbeats in a row the CP answers UNAUTHENTICATED. One
// that is served between starts the count again, and a CP that cannot say
// counts for nothing.
func TestMustJoinAfterThreeRefusals(t *testing.T) {
	x := require.New(t)
	now := time.Now()
	ca, err := pki.NewCA("ca", now)
	x.NoError(err)
	a := &Agent{HardwareId: "x", Store: pki.Store{Dir: t.TempDir()}}
	x.NoError(a.Init())
	x.True(a.MustJoin(), "nothing held yet")
	id := pdid.New(31)
	x.NoError(a.Store.SetCert(issue(t, ca, a.key, id, now), ca.Bundle()))
	a = &Agent{HardwareId: "x", Store: a.Store}
	x.NoError(a.Init())
	x.False(a.MustJoin())

	refused, away := status.Error(codes.Unauthenticated, "who is asking?"), status.Error(codes.Unavailable, "no database")
	a.Answered(refused)
	a.Answered(refused)
	a.Answered(nil)
	a.Answered(refused)
	a.Answered(away)
	a.Answered(refused)
	for range 100 {
		a.Answered(away)
	}
	x.False(a.MustJoin())
	a.Answered(refused)
	x.True(a.MustJoin())

	// Run out by this host's clock.
	a = &Agent{HardwareId: "x", Store: a.Store, Now: func() time.Time { return now.Add(pki.HostLifetime + time.Hour) }}
	x.NoError(a.Init())
	x.True(a.MustJoin())
	a.Answered(nil)
	x.False(a.MustJoin(), "the CP takes it: the clock is wrong")
	a.Answered(away)
	x.True(a.MustJoin())
}

// Joining again keeps the key while the certificate is good, and takes a
// new one only when it ran out.
func TestAdmitKeepsTheKeyUnlessExpired(t *testing.T) {
	x := require.New(t)
	now := time.Now()
	ca, err := pki.NewCA("ca", now)
	x.NoError(err)
	cp := &remembers{adoptsAnybody: adoptsAnybody{ca: ca}}
	addr := controlPlane(t, ca, cp)
	var log bytes.Buffer
	a := &Agent{HardwareId: "x", Store: pki.Store{Dir: t.TempDir()}, Cp: addr, CaHash: pki.Fingerprint(ca.Cert), JoinEvery: 10 * time.Millisecond, Log: slog.New(slog.NewTextHandler(&log, nil))}
	x.NoError(a.Init())
	key := a.Fingerprint()
	_, err = a.Admit(t.Context(), nodeJoin)
	x.NoError(err)
	first := a.Id()

	for range RefusedLimit {
		a.Answered(status.Error(codes.Unauthenticated, "who is asking?"))
	}
	_, err = a.Admit(t.Context(), nodeJoin)
	x.NoError(err)
	x.NotEqual(first, a.Id(), "the row it was given now")
	x.Equal(key, a.Fingerprint())
	x.False(a.MustJoin())
	x.Equal(1, strings.Count(log.String(), "refused the certificate"))

	// Run out, and the CP has nothing newer for the key.
	expired := issue(t, ca, a.key, a.Id(), now.Add(-pki.HostLifetime-time.Hour))
	cp.known, cp.key = api.JoinAnswer_builder{State: api.HostState_HOST_STATE_ADOPTED, Id: a.Id().Bytes(), Certificate: expired, CaBundle: ca.Bundle()}.Build(), key
	x.NoError(a.Store.SetCert(expired, ca.Bundle()))
	_, err = a.Admit(t.Context(), nodeJoin)
	x.NoError(err)
	x.NotEqual(key, a.Fingerprint())
	x.Equal(1, strings.Count(log.String(), "has expired"))
	x.Len(cp.seen, 4)

	// Run out, and the CP issues the key a new one: it keeps it.
	key, cp.known = a.Fingerprint(), nil
	x.NoError(a.Store.SetCert(issue(t, ca, a.key, a.Id(), now.Add(-pki.HostLifetime-time.Hour)), ca.Bundle()))
	_, err = a.Admit(t.Context(), nodeJoin)
	x.NoError(err)
	x.Equal(key, a.Fingerprint())
}

// Whoever refuses a host gains nothing by it: joining again, it verifies
// against the bundle it pinned, `ca_hash` or none, and a CP of another CA
// is not joined, not even after the certificate ran out.
func TestRejoinKeepsThePin(t *testing.T) {
	now := time.Now()
	real, err := pki.NewCA("shale", now)
	require.NoError(t, err)
	theirs, err := pki.NewCA("shale", now)
	require.NoError(t, err)
	for _, hash := range []string{"", pki.Fingerprint(real.Cert)} {
		for _, issued := range []time.Time{now, now.Add(-pki.HostLifetime - time.Hour)} {
			x := require.New(t)
			cp := &remembers{adoptsAnybody: adoptsAnybody{ca: theirs}}
			st := pki.Store{Dir: t.TempDir()}
			k, err := st.Key()
			x.NoError(err)
			id := pdid.New(31)
			held := issue(t, real, k, id, issued)
			x.NoError(st.SetCert(held, real.Bundle()))
			a := &Agent{HardwareId: "x", Store: st, Cp: controlPlane(t, theirs, cp), CaHash: hash, JoinEvery: 10 * time.Millisecond, Log: slog.New(slog.DiscardHandler)}
			x.NoError(a.Init())
			for range RefusedLimit {
				a.Answered(status.Error(codes.Unauthenticated, "who is asking?"))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			_, err = a.Admit(ctx, nodeJoin)
			cancel()
			x.Error(err)
			x.Empty(cp.seen, "it was not asked")
			bundle, err := st.Bundle()
			x.NoError(err)
			x.Equal(real.Bundle(), bundle)
			x.Equal(id, a.Id())
		}
	}
}

// sources has the machine offer what a packaged x86 host does: a DMI UUID
// only root reads (not there, for the test), the unit's copy of it when
// `unit` is set, and a machine-id.
func sources(t *testing.T, unit bool) {
	t.Helper()
	dir := t.TempDir()
	was := hostid.Sources
	t.Cleanup(func() { hostid.Sources = was })
	hostid.Sources = []hostid.Source{
		{Path: filepath.Join(dir, "none"), Kind: api.HardwareIdKind_HARDWARE_ID_KIND_DMI},
		{Path: filepath.Join(dir, "copy"), Kind: api.HardwareIdKind_HARDWARE_ID_KIND_DMI, Copy: true},
		{Path: filepath.Join(dir, "machine-id"), Kind: api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID},
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "machine-id"), []byte("feed\n"), 0o600))
	if unit {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "copy"), []byte("4C4C4544-0042\n"), 0o600))
	}
}

// A host adopted under its machine-id, by a release whose unit left it
// nothing better, joins under it for as long as its state directory lives;
// one that joins for the first time does with the DMI UUID.
func TestUpgradeKeepsTheAdoptedIdentity(t *testing.T) {
	x := require.New(t)
	now := time.Now()
	ca, err := pki.NewCA("ca", now)
	x.NoError(err)
	joins := func(st pki.Store) *api.HostJoin {
		t.Helper()
		a := &Agent{Store: st, Log: slog.New(slog.DiscardHandler)}
		x.NoError(a.Init())
		hj, err := a.HostJoin()
		x.NoError(err)

		return hj
	}

	// What the release before leaves: a key, a certificate, no identity.
	st := pki.Store{Dir: t.TempDir()}
	k, err := st.Key()
	x.NoError(err)
	x.NoError(st.SetCert(issue(t, ca, k, pdid.New(31), now.Add(-pki.HostLifetime-time.Hour)), ca.Bundle()))
	sources(t, true)
	hj := joins(st)
	x.Equal("feed", hj.GetHardwareId())
	x.Equal(api.HardwareIdKind_HARDWARE_ID_KIND_MACHINE_ID, hj.GetHardwareIdKind())

	x.Equal("4c4c4544-0042", joins(pki.Store{Dir: t.TempDir()}).GetHardwareId(), "a fresh join")

	// One adopted under the UUID keeps it on a boot that offers none.
	cp := &remembers{adoptsAnybody: adoptsAnybody{ca: ca}}
	fresh := &Agent{Store: pki.Store{Dir: t.TempDir()}, Cp: controlPlane(t, ca, cp), Log: slog.New(slog.DiscardHandler)}
	x.NoError(fresh.Init())
	_, err = fresh.Admit(t.Context(), nodeJoin)
	x.NoError(err)
	sources(t, false)
	x.Equal("4c4c4544-0042", joins(fresh.Store).GetHardwareId())
	x.Equal("feed", joins(st).GetHardwareId())
}

// The fallback is said once, with why, and not of a host that has its row.
func TestFallbackIsSaid(t *testing.T) {
	x := require.New(t)
	sources(t, false)
	var log bytes.Buffer
	a := &Agent{Store: pki.Store{Dir: t.TempDir()}, Log: slog.New(slog.NewTextHandler(&log, nil))}
	x.NoError(a.Init())
	_, err := a.HostJoin()
	x.NoError(err)
	x.Equal(1, strings.Count(log.String(), "no hardware identity could be read"))
	x.Contains(log.String(), "no such file")

	log.Reset()
	sources(t, true)
	a = &Agent{Store: pki.Store{Dir: t.TempDir()}, Log: a.Log}
	x.NoError(a.Init())
	x.Empty(log.String())
}
