package cli

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/shale/api"
)

// hostsConn answers Get with a waiting node and keeps the Adopt it is sent.
type hostsConn struct {
	grpc.ClientConnInterface
	getErr  error
	asked   []string
	adopted *api.NodeAdoptRequest
	others  []*api.HostJoin
}

func (c *hostsConn) Invoke(_ context.Context, method string, req, resp any, _ ...grpc.CallOption) error {
	c.asked = append(c.asked, method)
	switch r := req.(type) {
	case *api.NodeGetRequest:
		if c.getErr != nil {
			return c.getErr
		}
		proto.Merge(resp.(proto.Message), api.Node_builder{Id: r.GetRef().GetId(), Hostname: "rack-7", HardwareId: "hw-7", Join: api.HostJoin_builder{
			SourceAddress: "192.0.2.7", KeyFingerprint: "sha256:0123456789abcdef", Others: c.others,
		}.Build()}.Build())
	case *api.NodeAdoptRequest:
		c.adopted = r
	}
	return nil
}

// `node adopt` shows the host it adopts and adopts that one's key, unless
// the operator named the key they were given.
func TestAdoptCarriesTheKeyItShows(t *testing.T) {
	adopt := func(c *hostsConn, req *api.NodeAdoptRequest) string {
		var said strings.Builder
		_, err := api.NewNodeServiceClient(adoptConn{c, &said}).Adopt(t.Context(), req)
		require.NoError(t, err)
		return said.String()
	}
	ref := api.NodeRef_builder{Id: []byte("0123456789abcdef")}.Build()

	c := &hostsConn{}
	said := adopt(c, api.NodeAdoptRequest_builder{Ref: ref}.Build())
	require.Equal(t, "sha256:0123456789abcdef", c.adopted.GetKeyFingerprint())
	for _, v := range []string{"rack-7", "hw-7", "192.0.2.7", "sha256:0123456789abcdef"} {
		require.Contains(t, said, v)
	}

	c = &hostsConn{}
	require.Empty(t, adopt(c, api.NodeAdoptRequest_builder{Ref: ref, KeyFingerprint: "sha256:theirs"}.Build()))
	require.Equal(t, "sha256:theirs", c.adopted.GetKeyFingerprint())
	require.Len(t, c.asked, 1)

	// Two ask for it: both are shown, and which is not for the CLI to say.
	c = &hostsConn{others: []*api.HostJoin{api.HostJoin_builder{SourceAddress: "203.0.113.66", KeyFingerprint: "sha256:other"}.Build()}}
	said = adopt(c, api.NodeAdoptRequest_builder{Ref: ref}.Build())
	require.Empty(t, c.adopted.GetKeyFingerprint())
	for _, v := range []string{"sha256:0123456789abcdef", "sha256:other", "203.0.113.66"} {
		require.Contains(t, said, v)
	}

	c = &hostsConn{getErr: status.Error(codes.PermissionDenied, "no")}
	require.Contains(t, adopt(c, api.NodeAdoptRequest_builder{Ref: ref}.Build()), "not checked")
	require.Empty(t, c.adopted.GetKeyFingerprint())
}
