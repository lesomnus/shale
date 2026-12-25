package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cli"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/internal/testroster"
)

func lanAt(address string) []*api.HostInterface {
	return []*api.HostInterface{
		api.HostInterface_builder{Name: "eth0", Addresses: []string{address + "/24"}, Mac: "02:00:00:00:00:01", Kind: api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN, DefaultRoute: true}.Build(),
		api.HostInterface_builder{Name: "tailscale0", Addresses: []string{"100.64.0.3/32"}, Kind: api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN}.Build(),
	}
}

// Where a producer is, is on its row while it waits to be adopted and after
// (§34.10), with the address its heartbeats come from; it follows the
// machine, is no line on the trail, and is what the command line lists. A
// person who holds the basics alone, another tenant's operator and the
// producers' own API say nothing of it.
func TestProducerSaysWhereItIs(t *testing.T) {
	alsoServes(t, "globex")
	c := start(t, func(c *cmd.Config) {
		c.Auth.Operators = identity.OperatorsConfig{Tenant: "acme", Ttl: time.Second}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	admin := c.dial("@acme/admin")
	producers := api.NewProducerServiceClient(admin)
	acme := api.TenantRef_builder{Alias: z.Ptr("acme")}.Build()
	set, err := api.NewSetServiceClient(admin).Add(ctx, api.SetAddRequest_builder{Tenant: acme, Alias: "lobby"}.Build())
	require.NoError(t, err)

	var address atomic.Value
	address.Store("10.1.2.80")
	p, err := producer.New(producer.Config{
		StateDir: filepath.Join(t.TempDir(), "producer"), Cp: "http://" + c.running.TenantAddr, Dev: true, Tenant: "acme",
		Sources:           []producer.SourceConfig{{Alias: "door", Input: "raw:" + samplePath(t), Fps: 30, MaxBitrate: 2_000_000, Format: "h264"}},
		Mode:              api.UploadMode_UPLOAD_MODE_LIVE,
		HeartbeatInterval: 500 * time.Millisecond, AllocationHorizon: time.Minute, Buffer: 64 << 20,
		Network: func() []*api.HostInterface { return lanAt(address.Load().(string)) },
	})
	require.NoError(t, err)
	done := make(chan struct{})
	go func() { defer close(done); p.Run(ctx) }()
	defer func() { cancel(); <-done }()

	pending := adoptProducer(t, ctx, producers, set)
	require.Equal(t, "10.1.2.80", pending.GetNetwork().GetAddress(), "seen before it is adopted")
	require.False(t, pending.GetNetwork().HasObservedAddress(), "anybody can join")
	ref := api.ProducerRef_builder{Id: pending.GetId()}.Build()
	var row *api.Producer
	at := func(want string) func() bool {
		return func() bool {
			v, err := producers.Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
			row = v
			return err == nil && v.GetNetwork().GetAddress() == want && v.GetNetwork().GetObservedAddress() == "127.0.0.1"
		}
	}
	require.Eventually(t, at("10.1.2.80"), 30*time.Second, 100*time.Millisecond)
	require.Len(t, row.GetInterfaces(), 2)
	require.Equal(t, "02:00:00:00:00:01", row.GetInterfaces()[0].GetMac())
	since := row.GetNetwork().GetDateObserved().AsTime()
	address.Store("10.1.2.99")
	require.Eventually(t, at("10.1.2.99"), 30*time.Second, 100*time.Millisecond, "the machine got another address")
	require.Equal(t, []string{"10.1.2.99/24"}, row.GetInterfaces()[0].GetAddresses())
	require.True(t, row.GetNetwork().GetDateObserved().AsTime().Equal(since), "still seen at the one address")

	// The command line.
	shale := func(args ...string) string {
		var out, errs bytes.Buffer
		x := cli.Cmd(&cmd.Config{})
		x.Writer, x.ErrWriter = &out, &errs
		require.NoError(t, x.Run(ctx, append([]string{"--addr", "http://" + c.running.TenantAddr, "--cluster-addr", "http://" + c.running.ClusterAddr, "--as", "@acme/admin"}, args...)), "%v: %s", args, errs.String())
		return out.String()
	}
	table := shale("producer", "ls", "-o", "table")
	t.Logf("producer ls -o table\n%s", table)
	require.Contains(t, table, "ADDRESS")
	require.Contains(t, table, "10.1.2.99")
	require.NotContains(t, table, "100.64.0.3")
	wide := shale("producer", "ls", "-o", "wide")
	t.Logf("producer ls -o wide\n%s", wide)
	require.Contains(t, wide, "eth0=10.1.2.99 tailscale0=100.64.0.3")
	require.Contains(t, wide, "127.0.0.1")
	got := shale("producer", "get", mustPdid(t, row.GetId()).String())
	t.Logf("producer get\n%s", got)
	require.Contains(t, got, "02:00:00:00:00:01")
	for _, kind := range []string{"node", "relay", "satellite"} {
		v := shale(kind, "ls", "-o", "wide")
		t.Logf("%s ls -o wide\n%s", kind, v)
		require.Contains(t, v, "OBSERVED")
	}

	// A move is no decision anybody made.
	trail, err := api.NewAuditServiceClient(c.dialCluster(c.operator())).List(ctx, api.AuditListRequest_builder{Size: 500}.Build())
	require.NoError(t, err)
	for _, v := range trail.GetItems() {
		require.NotContains(t, v.String(), "10.1.2.99")
	}

	// Who reads it: whoever may read the producer.
	_, err = c.roster.AddPerson(ctx, "acme", "carol", "Carol")
	require.NoError(t, err)
	asCarol := api.NewProducerServiceClient(c.dial("@acme/carol"))
	_, err = asCarol.List(ctx, api.ProducerListRequest_builder{}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err), "the basics: %v", err)
	_, err = asCarol.Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
	require.Equal(t, codes.PermissionDenied, status.Code(err), "the basics: %v", err)

	boss, _, err := c.roster.Seed(ctx, "globex", "boss")
	require.NoError(t, err)
	_, err = c.roster.Grant(ctx, "globex", testroster.OperatorRole, []string{identity.Everything}, boss.Id)
	require.NoError(t, err)
	theirs := c.dial("@globex/boss")
	require.Eventually(t, func() bool {
		vs, err := api.NewProducerServiceClient(theirs).List(ctx, api.ProducerListRequest_builder{}.Build())
		return err == nil && len(vs.GetItems()) == 0
	}, 15*time.Second, 200*time.Millisecond, "another tenant's operator sees none of them")
	_, err = api.NewProducerServiceClient(theirs).Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)

	// And the cluster's hosts are not a tenant's to read, whoever asks.
	for _, conn := range []*grpc.ClientConn{admin, theirs} {
		_, err = api.NewNodeServiceClient(conn).List(ctx, api.NodeListRequest_builder{}.Build())
		require.Error(t, err)
		_, err = api.NewSatelliteServiceClient(conn).List(ctx, api.SatelliteListRequest_builder{}.Build())
		require.Error(t, err)
	}
}

// Behind a proxy the AddressPolicy trusts, the address a host is seen at is
// the one the proxy names (§34.10), as a join is counted by.
func TestObservedAddressThroughATrustedProxy(t *testing.T) {
	c := start(t)
	ctx := t.Context()
	// Dialed before the policy, so with no header.
	admin, ops := c.dial("@acme/admin"), c.dialCluster(c.operator())
	set, err := api.NewSetServiceClient(admin).Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "lobby"}.Build())
	require.NoError(t, err)
	pols := api.NewAddressPolicyServiceClient(ops)
	pol, err := pols.Add(ctx, api.AddressPolicyAddRequest_builder{
		Alias: "proxied", Version: 1, Params: api.AddressParams_builder{Resolver: "advertised", TrustedProxies: []string{"127.0.0.1"}}.Build(),
	}.Build())
	require.NoError(t, err)

	joined, err := api.NewProducerServiceClient(plainConn(t, c.running.TenantAddr)).Join(ctx, api.ProducerJoinRequest_builder{Tenant: "acme", Host: strangerJoin(t, "pi")}.Build())
	require.NoError(t, err)
	ref := api.ProducerRef_builder{Id: joined.GetAnswer().GetId()}.Build()
	_, err = api.NewProducerServiceClient(admin).Adopt(ctx, api.ProducerAdoptRequest_builder{Ref: ref, Set: api.SetRef_builder{Id: set.GetId()}.Build()}.Build())
	require.NoError(t, err)
	_, err = pols.Activate(ctx, api.AddressPolicyActivateRequest_builder{Ref: api.AddressPolicyRef_builder{Id: pol.GetId()}.Build()}.Build())
	require.NoError(t, err)

	beat := func(from string) error {
		opts := append([]grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				if err != nil {
					return nil, err
				}
				_, err = fmt.Fprintf(conn, "PROXY TCP4 %s 10.0.0.1 51234 7400\r\n", from)
				return conn, err
			}),
		}, auth.Inject(auth.PlainProvider(mustPdid(t, ref.GetId()).String()))...)
		conn, err := grpc.NewClient(c.running.TenantAddr, opts...)
		require.NoError(t, err)
		defer conn.Close()
		_, err = api.NewProducerServiceClient(conn).Heartbeat(ctx, api.ProducerHeartbeatRequest_builder{}.Build())
		return err
	}
	require.Eventually(t, func() bool {
		if beat("203.0.113.7") != nil {
			return false
		}
		v, err := api.NewProducerServiceClient(admin).Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
		return err == nil && v.GetNetwork().GetObservedAddress() == "203.0.113.7" && !v.GetNetwork().HasAddress()
	}, 20*time.Second, 200*time.Millisecond)
	require.NoError(t, beat("203.0.113.8"))
	v, err := api.NewProducerServiceClient(admin).Get(ctx, api.ProducerGetRequest_builder{Ref: ref}.Build())
	require.NoError(t, err)
	require.Equal(t, "203.0.113.8", v.GetNetwork().GetObservedAddress())
}
