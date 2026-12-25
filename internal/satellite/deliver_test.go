package satellite

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
)

// awayCp is a control plane that cannot be reached until back is closed, and
// then answers Reallocate with next.
type awayCp struct {
	*laminae
	back  chan struct{}
	next  *api.Allocation
	asked atomic.Int32
}

func (c *awayCp) Renew(context.Context, *api.LaminaRenewRequest, ...grpc.CallOption) (*api.Allocation, error) {
	return nil, status.Error(codes.InvalidArgument, "the attempt ended")
}

func (c *awayCp) Reallocate(context.Context, *api.LaminaReallocateRequest, ...grpc.CallOption) (*api.Allocation, error) {
	c.asked.Add(1)
	select {
	case <-c.back:
		return c.next, nil
	default:
		return nil, status.Error(codes.Unavailable, "away")
	}
}

// A held segment whose attempts expired is kept while the CP cannot be asked
// for another, until abandon_timeout as any other: it was given up at the
// first Reallocate that failed (#411).
func TestDeliveryWaitsForAReallocation(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	cp, _ := r.accepting(32 << 20)
	p := r.producer(true)
	lamina := pdid.New(9)
	away := &awayCp{laminae: cp, back: make(chan struct{}), next: r.allocation(p, lamina, []*node{n}, nil)}
	r.proxy.Laminae = away

	// Due for renewal, which the CP will not do.
	al := r.allocation(p, lamina, []*node{n}, func(_ int, c *api.TokenClaims) {
		c.SetIat(timestamppb.New(time.Now().Add(-10 * time.Hour)))
	})
	hd := api.Handoff_builder{Allocation: al, ResumeTimeoutMs: 5000, AbandonTimeoutMs: 60000}.Build()
	require.Equal(t, http.StatusAccepted, r.handoffPut(p, al, 0, []byte("abcdef"), true, 6, hd).StatusCode)
	require.Eventually(t, func() bool { return away.asked.Load() > 0 }, patience, time.Millisecond)
	close(away.back)
	require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 }, patience, 10*time.Millisecond, "delivered once the CP is back")
	_, failures := cp.reported()
	require.Empty(t, failures)
}

// laterCp answers Reallocate with next from the second time on.
type laterCp struct {
	*laminae
	next  *api.Allocation
	asked atomic.Int32
}

func (c *laterCp) Reallocate(context.Context, *api.LaminaReallocateRequest, ...grpc.CallOption) (*api.Allocation, error) {
	if c.asked.Add(1) == 2 {
		return c.next, nil
	}

	return nil, status.Error(codes.ResourceExhausted, "no candidate")
}

// Bytes that reach another node are progress though an earlier one had read
// as far: the segment is not abandoned while it is being sent (#411).
func TestDeliveryToAnotherNodeIsProgress(t *testing.T) {
	const abandon = time.Second
	first, second := newNode(t), newNode(t)
	first.answer = func(w http.ResponseWriter) { w.WriteHeader(http.StatusForbidden) }
	var n atomic.Int32
	taken := second.answer
	second.answer = func(w http.ResponseWriter) {
		if n.Add(1) > 1 {
			taken(w)
			return
		}
		time.Sleep(abandon + abandon/2)
		w.WriteHeader(http.StatusForbidden)
	}
	r := newRig(t, 64<<20, 64<<10, first, second)
	cp, _ := r.accepting(32 << 20)
	p := r.producer(true)
	lamina := pdid.New(9)
	next := r.allocation(p, lamina, []*node{first, second}, nil)
	next.SetCandidates(next.GetCandidates()[1:])
	r.proxy.Laminae = &laterCp{laminae: cp, next: next}

	al := r.allocation(p, lamina, []*node{first}, nil)
	hd := api.Handoff_builder{Allocation: al, ResumeTimeoutMs: 5000, AbandonTimeoutMs: abandon.Milliseconds()}.Build()
	require.Equal(t, http.StatusAccepted, r.handoffPut(p, al, 0, []byte("abcdef"), true, 6, hd).StatusCode)
	require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 || r.proxy.givenUp.Load() == 1 }, patience, 10*time.Millisecond)
	_, failures := cp.reported()
	require.Empty(t, failures)
}
