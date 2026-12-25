package core

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/lesomnus/payday/frame"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/pki"
)

func from(ctx context.Context, address string) context.Context {
	return peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(address), Port: 40000}})
}

// located is what a host's row says of where it is.
type locatedRow interface {
	GetInterfaces() []*api.HostInterface
	GetNetwork() *api.HostNetwork
}

// TestHostNetwork: every kind of host's row says where the host is, from
// what it reports and from where its heartbeats come, and is written of it
// only when that changes.
func TestHostNetwork(t *testing.T) {
	f := newCapFixture(t)
	beats := map[string]func(ctx context.Context, ifs []*api.HostInterface) error{
		"producer": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.Producer().Heartbeat(ctx, api.ProducerHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
		"reader": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.Reader().Heartbeat(ctx, api.ReaderHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
		"node": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.Node().Heartbeat(ctx, api.NodeHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
		"relay": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.Relay().Heartbeat(ctx, api.RelayHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
		"satellite": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.Satellite().Heartbeat(ctx, api.SatelliteHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
		"camera-worker": func(ctx context.Context, ifs []*api.HostInterface) error {
			_, err := f.core.CameraWorker().Heartbeat(ctx, api.CameraWorkerHeartbeatRequest_builder{Interfaces: ifs}.Build())
			return err
		},
	}
	rows := map[string]func(id []byte) (locatedRow, error){
		"producer": func(id []byte) (locatedRow, error) {
			return f.sink.Producer().Get(t.Context(), api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: id}.Build()}.Build())
		},
		"reader": func(id []byte) (locatedRow, error) {
			return f.sink.Reader().Get(t.Context(), api.ReaderGetRequest_builder{Ref: api.ReaderRef_builder{Id: id}.Build()}.Build())
		},
		"node": func(id []byte) (locatedRow, error) {
			return f.sink.Node().Get(t.Context(), api.NodeGetRequest_builder{Ref: api.NodeRef_builder{Id: id}.Build()}.Build())
		},
		"relay": func(id []byte) (locatedRow, error) {
			return f.sink.Relay().Get(t.Context(), api.RelayGetRequest_builder{Ref: api.RelayRef_builder{Id: id}.Build()}.Build())
		},
		"satellite": func(id []byte) (locatedRow, error) {
			return f.sink.Satellite().Get(t.Context(), api.SatelliteGetRequest_builder{Ref: api.SatelliteRef_builder{Id: id}.Build()}.Build())
		},
		"camera-worker": func(id []byte) (locatedRow, error) {
			return f.sink.CameraWorker().Get(t.Context(), api.CameraWorkerGetRequest_builder{Ref: api.CameraWorkerRef_builder{Id: id}.Build()}.Build())
		},
	}
	eth0 := func(address string) []*api.HostInterface {
		return []*api.HostInterface{
			api.HostInterface_builder{Name: "docker0", Addresses: []string{"172.17.0.1/16"}, Kind: api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER}.Build(),
			api.HostInterface_builder{Name: "eth0", Addresses: []string{address + "/24"}, Mac: "02:00:00:00:00:01", Kind: api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN, DefaultRoute: true}.Build(),
		}
	}
	for _, h := range joiners(t, f) {
		t.Run(h.kind, func(t *testing.T) {
			key, err := pki.NewHostKey()
			require.NoError(t, err)
			joined, err := h.join(key)
			require.NoError(t, err)
			id := joined.GetId()
			require.NoError(t, h.adopt(id))
			row := func() locatedRow {
				v, err := rows[h.kind](id)
				require.NoError(t, err)
				return v
			}
			require.False(t, row().GetNetwork().HasAddress(), "it reported nothing")

			tenant := f.tenant.GetId()
			beat := func(address string, ifs []*api.HostInterface) {
				t.Helper()
				f.now = f.now.Add(time.Second)
				fr := frame.New(mustId(id), mustId(tenant), frame.Whole())
				if w, ok := row().(*api.CameraWorker); ok {
					fr.Row = w
				}
				require.NoError(t, beats[h.kind](from(frame.Into(context.Background(), fr), address), ifs))
			}

			// A host that predates the report: the CP still knows where its
			// calls come from.
			beat("203.0.113.7", nil)
			v := row().GetNetwork()
			require.False(t, v.HasAddress())
			require.Equal(t, "203.0.113.7", v.GetObservedAddress())
			require.True(t, v.GetDateObserved().AsTime().Equal(f.now))
			since := f.now

			beat("203.0.113.7", eth0("10.1.2.80"))
			require.Len(t, row().GetInterfaces(), 2)
			v = row().GetNetwork()
			require.Equal(t, "10.1.2.80", v.GetAddress())
			require.Equal(t, "eth0=10.1.2.80", v.GetAddresses())
			require.True(t, v.GetDateObserved().AsTime().Equal(since), "the same address, seen since then")

			beat("203.0.113.7", nil)
			require.Equal(t, "10.1.2.80", row().GetNetwork().GetAddress(), "nothing new is not nothing")
			require.Len(t, row().GetInterfaces(), 2)

			beat("::ffff:203.0.113.8", eth0("10.1.2.81"))
			v = row().GetNetwork()
			require.Equal(t, "10.1.2.81", v.GetAddress())
			require.Equal(t, "203.0.113.8", v.GetObservedAddress())
			require.True(t, v.GetDateObserved().AsTime().Equal(f.now))
		})
	}
}

// A producer that waits says where it is, so that whoever is to adopt it
// can look; what the join came from is in its request, not observed.
func TestPendingHostSaysWhereItIs(t *testing.T) {
	f := newCapFixture(t)
	joiners(t, f)
	key, err := pki.NewHostKey()
	require.NoError(t, err)
	csr, err := key.CSR("pi")
	require.NoError(t, err)
	join := func(ifs ...*api.HostInterface) *api.Producer {
		v, err := f.core.Producer().Join(from(t.Context(), "203.0.113.7"), api.ProducerJoinRequest_builder{
			Tenant:     "acme",
			Host:       api.HostJoin_builder{HardwareId: "pi", Hostname: "pi", Csr: csr, KeyFingerprint: key.Fingerprint()}.Build(),
			Interfaces: ifs,
		}.Build())
		require.NoError(t, err)
		p, err := f.sink.Producer().Get(t.Context(), api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: v.GetAnswer().GetId()}.Build()}.Build())
		require.NoError(t, err)
		return p
	}
	at := func(address string) *api.HostInterface {
		return api.HostInterface_builder{Name: "eth0", Addresses: []string{address}}.Build()
	}
	p := join(at("10.1.2.80/24"))
	require.Equal(t, "10.1.2.80", p.GetNetwork().GetAddress())
	require.False(t, p.GetNetwork().HasObservedAddress())
	require.Equal(t, "203.0.113.7", p.GetJoin().GetSourceAddress())
	require.Equal(t, "10.1.2.81", join(at("10.1.2.81/24")).GetNetwork().GetAddress(), "it moved while it waited")
	// What cannot be an address is not kept, and does not keep it out.
	require.Equal(t, "10.1.2.81", join(at("evil.example.com")).GetNetwork().GetAddress())
}

// Where a host is, is the host's and the CP's to say.
func TestHostNetworkIsNotPatched(t *testing.T) {
	f := newCapFixture(t)
	ref := api.ProducerRef_builder{Id: []byte("0123456789abcdef")}.Build()
	for _, req := range []*api.ProducerPatchRequest{
		api.ProducerPatchRequest_builder{Ref: ref, Network: &api.HostNetwork{}}.Build(),
		api.ProducerPatchRequest_builder{Ref: ref, Interfaces: []*api.HostInterface{{}}}.Build(),
	} {
		_, err := f.core.Producer().Patch(f.ctx, req)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
	_, err := f.core.Satellite().Patch(f.ctx, api.SatellitePatchRequest_builder{Ref: api.SatelliteRef_builder{Id: ref.GetId()}.Build(), Network: &api.HostNetwork{}}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
