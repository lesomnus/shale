package e2e_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/pki"
)

func strangerJoin(t *testing.T, hardware string) *api.HostJoin {
	t.Helper()
	key, err := pki.NewHostKey()
	require.NoError(t, err)
	csr, err := key.CSR("stranger")
	require.NoError(t, err)

	return api.HostJoin_builder{HardwareId: hardware, Hostname: "stranger", Csr: csr, KeyFingerprint: key.Fingerprint()}.Build()
}

// A host's own calls are not served on the listeners browsers use
// (`allow_web`), which a deployment opens to people: neither API's, in none
// of the protocols the listener speaks. On the APIs' own listeners they
// are, and a person's calls are on both.
func TestBrowserListenersServeNoHost(t *testing.T) {
	c := startTLS(t)
	ctx := context.Background()
	addr := map[cmd.Surface]string{}
	require.Eventually(t, func() bool {
		for _, s := range []cmd.Surface{cmd.SurfaceTenant, cmd.SurfaceCluster} {
			addr[s] = c.cp.HttpAddr(s)
		}
		return addr[cmd.SurfaceTenant] != "" && addr[cmd.SurfaceCluster] != ""
	}, 10*time.Second, 50*time.Millisecond)

	web := &http.Client{Transport: &http.Transport{TLSClientConfig: c.clientTLS()}}
	for _, tt := range []struct {
		surface cmd.Surface
		method  string
		req     proto.Message
	}{
		{cmd.SurfaceTenant, api.ProducerService_Join_FullMethodName, api.ProducerJoinRequest_builder{Tenant: "acme", Host: strangerJoin(t, "web-producer")}.Build()},
		{cmd.SurfaceTenant, api.ReaderService_Join_FullMethodName, api.ReaderJoinRequest_builder{Tenant: "acme", Host: strangerJoin(t, "web-reader")}.Build()},
		{cmd.SurfaceTenant, api.CameraWorkerService_Join_FullMethodName, api.CameraWorkerJoinRequest_builder{Tenant: "acme", Host: strangerJoin(t, "web-worker")}.Build()},
		{cmd.SurfaceTenant, api.ProducerService_Heartbeat_FullMethodName, &api.ProducerHeartbeatRequest{}},
		{cmd.SurfaceCluster, api.NodeService_Join_FullMethodName, api.NodeJoinRequest_builder{Host: strangerJoin(t, "web-node")}.Build()},
		{cmd.SurfaceCluster, api.RelayService_Join_FullMethodName, api.RelayJoinRequest_builder{Host: strangerJoin(t, "web-relay")}.Build()},
		{cmd.SurfaceCluster, api.SatelliteService_Join_FullMethodName, api.SatelliteJoinRequest_builder{Host: strangerJoin(t, "web-satellite")}.Build()},
		{cmd.SurfaceCluster, api.NodeService_RenewCertificate_FullMethodName, &api.NodeRenewCertificateRequest{}},
	} {
		t.Run(tt.method, func(t *testing.T) {
			// Connect, as a page or a curl calls.
			body, err := protojson.Marshal(tt.req)
			require.NoError(t, err)
			r, err := http.NewRequest(http.MethodPost, "https://"+addr[tt.surface]+tt.method, bytes.NewReader(body))
			require.NoError(t, err)
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Connect-Protocol-Version", "1")
			resp, err := web.Do(r)
			require.NoError(t, err)
			said, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			require.Equal(t, http.StatusForbidden, resp.StatusCode, string(said))
			require.Contains(t, string(said), "permission_denied")

			// And gRPC, which the listener speaks too.
			conn := c.dial(addr[tt.surface], "@acme/admin")
			err = conn.Invoke(ctx, tt.method, tt.req, new(api.JoinAnswer))
			require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
			require.ErrorContains(t, err, "browser")
		})
	}

	// Nobody came in by it.
	ops := api.NewNodeServiceClient(c.dial(c.cluster, "@cluster/ops"))
	nodes, err := ops.List(ctx, api.NodeListRequest_builder{Size: 100}.Build())
	require.NoError(t, err)
	require.Empty(t, nodes.GetItems())

	// The API's own listener joins it, and a person is answered on both.
	joined, err := api.NewNodeServiceClient(c.dial(c.cluster, "")).Join(ctx, api.NodeJoinRequest_builder{Host: strangerJoin(t, "api-node")}.Build())
	require.NoError(t, err)
	require.NotEmpty(t, joined.GetAnswer().GetId())
	for _, conn := range []grpc.ClientConnInterface{c.dial(c.tenant, "@acme/admin"), c.dial(addr[cmd.SurfaceTenant], "@acme/admin")} {
		_, err := api.NewSetServiceClient(conn).List(ctx, api.SetListRequest_builder{}.Build())
		require.NoError(t, err)
	}
}
