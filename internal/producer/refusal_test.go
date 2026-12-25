package producer

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
)

// refusing answers `times` allocations with an error, then with one at al.
type refusing struct {
	api.UnimplementedLaminaServiceServer
	err   error
	times int32
	asked atomic.Int32
	al    *api.Allocation
}

func (r *refusing) Allocate(context.Context, *api.LaminaAllocateRequest) (*api.Allocation, error) {
	if r.asked.Add(1) <= r.times {
		return nil, r.err
	}

	return r.al, nil
}

// refusedRuntime runs a source's uploader with one segment and no
// allocation, against a CP that refuses it one.
func refusedRuntime(t *testing.T, r *refusing, patience time.Duration) *source {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(node.Close)
	r.al = allocationAt(t, node.Listener.Addr().String(), "laminae/refused-first")
	r.al.SetDateExpired(timestamppb.New(time.Now().Add(time.Hour)))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	api.RegisterLaminaServiceServer(srv, r)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	p, s, _ := dropRuntime(t)
	p.conn.Store(conn)
	p.cfg.Buffer, p.cfg.Now = 1<<30, time.Now
	p.order = []*source{s}
	p.uploader.Cfg.ResumeTimeout = patience
	s.row = &api.Source{}
	s.pending = []*Segment{segmentOfSize(1 << 10)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); p.uploads(ctx, s) }()
	t.Cleanup(func() { cancel(); <-done })

	return s
}

func (s *source) outcome() (stored, lost int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.stored, s.lost
}

// What the CP refuses for how the source or the producer stands just now
// says nothing about the segment, which is whole in RAM: it is kept, and
// stored once the CP answers.
func TestRefusalThatPassesKeepsTheSegment(t *testing.T) {
	for _, err := range []error{
		status.Error(codes.FailedPrecondition, "managed source is waiting for a starting ticket"),
		status.Error(codes.PermissionDenied, "camera Producer: Producer certificate expired or was revoked"),
		status.Error(codes.NotFound, "not found"),
	} {
		t.Run(status.Code(err).String(), func(t *testing.T) {
			t.Parallel()
			s := refusedRuntime(t, &refusing{err: err, times: 2}, time.Minute)
			require.Eventually(t, func() bool { stored, lost := s.outcome(); return stored+lost > 0 }, 15*time.Second, 10*time.Millisecond)
			stored, lost := s.outcome()
			require.Equal(t, int64(1), stored)
			require.Zero(t, lost)
		})
	}
}

// One that lasts is final after resume_timeout, and one about the segment
// itself at once: waiting would not change the answer (§16).
func TestRefusalThatStaysDropsTheSegment(t *testing.T) {
	t.Run("lasting", func(t *testing.T) {
		t.Parallel()
		r := &refusing{err: status.Error(codes.FailedPrecondition, "managed binding was removed"), times: 100}
		s := refusedRuntime(t, r, time.Second)
		require.Eventually(t, func() bool { _, lost := s.outcome(); return lost == 1 }, 15*time.Second, 10*time.Millisecond)
		require.Greater(t, r.asked.Load(), int32(1))
	})
	t.Run("the segment's", func(t *testing.T) {
		t.Parallel()
		r := &refusing{err: status.Error(codes.InvalidArgument, "date_started is further in the future than the horizon allows"), times: 100}
		s := refusedRuntime(t, r, time.Minute)
		require.Eventually(t, func() bool { _, lost := s.outcome(); return lost == 1 }, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, int32(1), r.asked.Load())
	})
}
