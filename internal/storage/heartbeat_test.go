package storage

import (
	"context"
	"log/slog"
	"net"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
)

type heartbeatCp struct {
	api.UnimplementedNodeServiceServer
	on func(*api.NodeHeartbeatRequest) error
}

func (c heartbeatCp) Heartbeat(_ context.Context, req *api.NodeHeartbeatRequest) (*api.NodeHeartbeatResponse, error) {
	if err := c.on(req); err != nil {
		return nil, err
	}
	var vs []*api.SinkAnswer
	for _, s := range req.GetSinks() {
		vs = append(vs, api.SinkAnswer_builder{SinkId: s.GetSinkId(), Serve: true, AcceptWrites: true}.Build())
	}

	return api.NodeHeartbeatResponse_builder{Sinks: vs}.Build(), nil
}

// A device that failed takes no new upload until the CP has answered a
// heartbeat that says so (§27): not one it did not answer, and not one that was
// on its way when the device failed.
func TestHeartbeatSettlesADeviceError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var on func(*api.NodeHeartbeatRequest) error
	gs := grpc.NewServer()
	api.RegisterNodeServiceServer(gs, heartbeatCp{on: func(req *api.NodeHeartbeatRequest) error { return on(req) }})
	go gs.Serve(l)
	defer gs.Stop()

	dir := t.TempDir()
	n, err := New(Config{StateDir: dir, Dev: true, Cp: "http://" + l.Addr().String(), Log: slog.New(slog.DiscardHandler)})
	require.NoError(t, err)
	require.NoError(t, n.agent.Init())
	s, err := OpenSink(SinkConfig{Path: filepath.Join(dir, "sink"), Device: "disk"}, DefaultWatermarks)
	require.NoError(t, err)
	defer s.Close()
	n.sinks, n.byId[s.Id] = []*Sink{s}, s
	defer n.resetClient()

	require.True(t, n.failed(s, opRead, syscall.EIO))
	require.False(t, s.AcceptsWrites())
	on = func(*api.NodeHeartbeatRequest) error { return status.Error(codes.Unavailable, "away") }
	require.Error(t, n.heartbeat(t.Context()))
	require.False(t, s.AcceptsWrites())

	on = func(req *api.NodeHeartbeatRequest) error {
		require.EqualValues(t, 1, req.GetDevices()[0].GetIoErrors())
		n.failed(s, opRead, syscall.EIO)

		return nil
	}
	require.NoError(t, n.heartbeat(t.Context()))
	require.False(t, s.AcceptsWrites(), "the CP has not heard of the second")

	on = func(req *api.NodeHeartbeatRequest) error {
		require.EqualValues(t, 2, req.GetDevices()[0].GetIoErrors())

		return nil
	}
	require.NoError(t, n.heartbeat(t.Context()))
	require.True(t, s.AcceptsWrites(), "from here it is the CP's to say")
}
