package core

import (
	"context"
	"testing"
	"time"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/pki"
)

// `auto_adopt` admits hosts nobody knew; it never hands a known host's
// identity to whoever names its hardware id with another key. That is
// `readopt`, manual by default, for every kind of host, and until an
// operator adopts it the row keeps the certificate serial and the
// addresses it had.
func TestAutoAdoptDoesNotReadoptAKnownHost(t *testing.T) {
	f := newCapFixture(t)
	f.core.d.AutoAdopt = func(pdid.Domain, *api.HostJoin, string) bool { return true }
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			theirs, err := pki.NewHostKey()
			require.NoError(t, err)
			joined, err := h.join(theirs)
			require.NoError(t, err)
			if joined.GetState() != api.HostState_HOST_STATE_ADOPTED {
				require.NoError(t, h.adopt(joined.GetId()))
			}

			other, err := pki.NewHostKey()
			require.NoError(t, err)
			for range 2 { // The poll after it is no different.
				got, err := h.join(other)
				require.NoError(t, err)
				require.Equal(t, joined.GetId(), got.GetId())
				require.Equal(t, api.HostState_HOST_STATE_PENDING, got.GetState())
				require.True(t, got.GetRejoin())
				require.Empty(t, got.GetCertificate())
			}
		})
	}
}

// What an unadopted rejoin says of itself does not move the known host.
// Adopted, it is where its first heartbeat says it is, and is asked to
// renew once for a certificate that names that. A renewal by the host
// itself drops a rejoin somebody else asked for in its name.
func TestRejoinDoesNotMoveAKnownNode(t *testing.T) {
	f := newCapFixture(t)
	f.core.d.AutoAdopt = func(pdid.Domain, *api.HostJoin, string) bool { return true }
	ctx := t.Context()
	joiners(t, f) // Gives the fixture its CA.
	at := func(address string) []*api.HostInterface {
		return []*api.HostInterface{api.HostInterface_builder{Name: "eth0", Addresses: []string{address + "/24"}}.Build()}
	}
	join := func(key *pki.HostKey, address string) *api.JoinAnswer {
		csr, err := key.CSR("node")
		require.NoError(t, err)
		v, err := f.core.Node().Join(ctx, api.NodeJoinRequest_builder{
			Host:           api.HostJoin_builder{HardwareId: "moved-node", Hostname: "node", Csr: csr, KeyFingerprint: key.Fingerprint()}.Build(),
			Interfaces:     at(address),
			DataAddress:    address + ":7410",
			ControlAddress: address + ":7411",
		}.Build())
		require.NoError(t, err)
		return v.GetAnswer()
	}
	hostKey := func() *pki.HostKey {
		key, err := pki.NewHostKey()
		require.NoError(t, err)
		return key
	}
	first := hostKey()
	joined := join(first, "192.0.2.10")
	require.Equal(t, api.HostState_HOST_STATE_ADOPTED, joined.GetState())
	ref := api.NodeRef_builder{Id: joined.GetId()}.Build()
	row := func() *api.Node {
		v, err := f.sink.Node().Get(ctx, api.NodeGetRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		return v
	}
	before := row()

	second := hostKey()
	require.Equal(t, api.HostState_HOST_STATE_PENDING, join(second, "203.0.113.66").GetState())
	after := row()
	require.Equal(t, before.GetCertSerial(), after.GetCertSerial())
	require.Equal(t, "192.0.2.10:7410", after.GetDataAddress())
	require.Equal(t, "192.0.2.10:7411", after.GetControlAddress())
	require.Equal(t, []string{"192.0.2.10/24"}, after.GetInterfaces()[0].GetAddresses())

	// The host it is renews: the row is its key's again.
	self := frame.Into(context.Background(), frame.New(mustId(joined.GetId()), mustId(f.tenant.GetId()), frame.Whole()))
	csr, err := first.CSR("node")
	require.NoError(t, err)
	_, err = f.core.Node().RenewCertificate(self, api.NodeRenewCertificateRequest_builder{Csr: csr}.Build())
	require.NoError(t, err)
	require.Equal(t, first.Fingerprint(), row().GetJoin().GetKeyFingerprint())
	require.False(t, row().GetJoin().GetRejoin())

	// And the new key's, adopted by an operator, from another address.
	require.Equal(t, api.HostState_HOST_STATE_PENDING, join(second, "192.0.2.20").GetState())
	_, err = f.core.Node().Adopt(f.ctx, api.NodeAdoptRequest_builder{Ref: ref}.Build())
	require.NoError(t, err)
	beat := func() bool {
		f.now = f.now.Add(time.Second)
		v, err := f.core.Node().Heartbeat(self, api.NodeHeartbeatRequest_builder{Interfaces: at("192.0.2.20"), DataAddress: "192.0.2.20:7410"}.Build())
		require.NoError(t, err)
		return v.GetRenewCertificate()
	}
	require.True(t, beat(), "its certificate names the address it was at")
	require.Equal(t, "192.0.2.20:7410", row().GetDataAddress())
	require.False(t, beat(), "asked once")
}

// Every kind of host's agent calls are its own, a kind added later included.
func TestHostOnlyNamesEveryKindOfHost(t *testing.T) {
	kinds := 0
	protoregistry.GlobalFiles.RangeFiles(func(f protoreflect.FileDescriptor) bool {
		for i := range f.Services().Len() {
			sv := f.Services().Get(i)
			if f.Package() != "shale" || sv.Methods().ByName("Join") == nil {
				continue
			}
			kinds++
			for _, m := range []string{"Join", "Heartbeat", "RenewCertificate"} {
				require.True(t, HostOnly("/"+string(sv.FullName())+"/"+m), "%s/%s", sv.FullName(), m)
			}
		}
		return true
	})
	require.Equal(t, 6, kinds)
}

// Requests with different keys for one hardware id wait beside each other
// (§33.4), for a host waiting the first time and for one back with a new
// key: the first stays in front while it asks, the row says the other too,
// and an operator adopts the one whose key they checked, whichever it is.
// Without a key there is nothing to choose by, and with one that does not
// ask, nothing to adopt. Before, the last to ask was all there was.
func TestAdoptIsOfTheKeySeen(t *testing.T) {
	f := newCapFixture(t)
	f.core.d.AutoAdopt = nil
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			hostKey := func() *pki.HostKey {
				key, err := pki.NewHostKey()
				require.NoError(t, err)
				return key
			}
			refused := func(err error, keys ...*pki.HostKey) {
				t.Helper()
				require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
				for _, k := range keys {
					require.ErrorContains(t, err, k.Fingerprint())
				}
			}
			waits := func(key *pki.HostKey) *api.JoinAnswer {
				t.Helper()
				a, err := h.join(key)
				require.NoError(t, err)
				require.Equal(t, api.HostState_HOST_STATE_PENDING, a.GetState())
				return a
			}
			for again, adopts := range []int{0, 1} {
				keys := []*pki.HostKey{hostKey(), hostKey()}
				a := waits(keys[0])
				require.Equal(t, again == 1, a.GetRejoin())
				waits(keys[1])
				waits(keys[0])
				waits(keys[1])
				refused(h.adoptKey(a.GetId(), ""), keys...)
				refused(h.adoptKey(a.GetId(), hostKey().Fingerprint()), keys...)

				require.NoError(t, h.adoptKey(a.GetId(), keys[adopts].Fingerprint()))
				got, err := h.join(keys[adopts])
				require.NoError(t, err)
				require.Equal(t, api.HostState_HOST_STATE_ADOPTED, got.GetState())
				require.Equal(t, keys[adopts].Fingerprint(), certifiedKey(got.GetCertificate()))

				// The other one is another key for a known host now, and does
				// not keep the host from its certificate.
				require.True(t, waits(keys[1-adopts]).GetRejoin())
				got, err = h.join(keys[adopts])
				require.NoError(t, err)
				require.Equal(t, api.HostState_HOST_STATE_ADOPTED, got.GetState())
				// One that stopped asking is forgotten.
				f.now = f.now.Add(joinAsking)
			}
			// However many ask, one that asked before them stays.
			first := hostKey()
			a := waits(first)
			for range 10 {
				waits(hostKey())
			}
			require.NoError(t, h.adoptKey(a.GetId(), first.Fingerprint()))
		})
	}
}
