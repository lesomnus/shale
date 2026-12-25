package cli

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
)

// rowsConn answers every kind's List with the same three hosts.
type rowsConn struct {
	grpc.ClientConnInterface
}

func (rowsConn) Invoke(_ context.Context, _ string, _, resp any, _ ...grpc.CallOption) error {
	pending, adopted := api.HostState_HOST_STATE_PENDING, api.HostState_HOST_STATE_ADOPTED
	old, back := timestamppb.New(time.Unix(1000, 0)), timestamppb.New(time.Unix(2000, 0))
	fresh := api.HostJoin_builder{SourceAddress: "192.0.2.1", KeyFingerprint: "sha256:fresh", DateJoined: back}.Build()
	known := api.HostJoin_builder{SourceAddress: "192.0.2.2", KeyFingerprint: "sha256:known", DateJoined: back, Rejoin: true}.Build()
	served := api.HostJoin_builder{KeyFingerprint: "sha256:served", Certificate: []byte("pem"), Rejoin: true}.Build()
	var out proto.Message
	switch resp.(type) {
	case *api.NodeListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.Node {
			return api.Node_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.NodeListResponse_builder{Items: []*api.Node{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	case *api.RelayListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.Relay {
			return api.Relay_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.RelayListResponse_builder{Items: []*api.Relay{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	case *api.SatelliteListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.Satellite {
			return api.Satellite_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.SatelliteListResponse_builder{Items: []*api.Satellite{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	case *api.ProducerListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.Producer {
			return api.Producer_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.ProducerListResponse_builder{Items: []*api.Producer{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	case *api.ReaderListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.Reader {
			return api.Reader_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.ReaderListResponse_builder{Items: []*api.Reader{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	case *api.CameraWorkerListResponse:
		row := func(alias string, s api.HostState, j *api.HostJoin) *api.CameraWorker {
			return api.CameraWorker_builder{Alias: alias, State: s, Join: j, DateCreated: old}.Build()
		}
		out = api.CameraWorkerListResponse_builder{Items: []*api.CameraWorker{row("fresh", pending, fresh), row("known", adopted, known), row("served", adopted, served)}}.Build()
	}
	proto.Merge(resp.(proto.Message), out)

	return nil
}

// `<kind> pending` shows a known host back with a new key, by the key an
// operator compares, and not one whose new key was adopted (§33.4).
func TestPendingShowsAKnownHostWithANewKey(t *testing.T) {
	kinds := 0
	for _, v := range stateViews {
		if v.verb != "pending" || v.group == "sink" {
			continue
		}
		kinds++
		t.Run(v.group, func(t *testing.T) {
			rows, err := v.list(t.Context(), rowsConn{})
			require.NoError(t, err)
			require.Len(t, rows, 2)
			require.Equal(t, "fresh", rows[0].alias)
			require.Contains(t, rows[0].detail, "sha256:fresh")
			require.NotContains(t, rows[0].detail, "known host")
			require.Equal(t, "known", rows[1].alias)
			require.Contains(t, rows[1].detail, "sha256:known (known host, new key)")
			require.Equal(t, int64(2000), rows[1].since.Unix(), "since it came back")
		})
	}
	require.Equal(t, 6, kinds)
}
