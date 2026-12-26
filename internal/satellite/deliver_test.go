package satellite

import (
	"context"
	"io"
	"net/http"
	"strconv"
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

// quiet makes a segment one whose producer has not been heard for long.
func (r *rig) quiet(al *api.Allocation) {
	h := r.proxy.heldOf(mustLamina(r.t, al))
	require.NotNil(r.t, h)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.touched = time.Now().Add(-time.Hour)
}

// The start of a segment whose producer went away is a node's only if a node
// has it: one that read some of it and refused does not, and the segment is
// LOST (#411).
func TestSweepReportsWhatNoNodeKept(t *testing.T) {
	for name, c := range map[string]struct {
		answer http.HandlerFunc
		lost   bool
	}{
		"refused": {func(w http.ResponseWriter, r *http.Request) {
			io.ReadFull(r.Body, make([]byte, 3))
			w.WriteHeader(http.StatusForbidden)
		}, true},
		"ended, nothing kept": {func(w http.ResponseWriter, r *http.Request) {
			io.ReadFull(r.Body, make([]byte, 3))
			w.Header().Set("Upload-Offset", "0")
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusServiceUnavailable)
		}, true},
		"ended, the start kept": {func(w http.ResponseWriter, r *http.Request) {
			io.ReadFull(r.Body, make([]byte, 3))
			w.Header().Set("Upload-Offset", "2")
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusServiceUnavailable)
		}, false},
		"being sent": {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			n := newNode(t)
			answered := make(chan struct{}, 16)
			n.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c.answer == nil {
					io.ReadFull(r.Body, make([]byte, 3))
					answered <- struct{}{}
					io.Copy(io.Discard, r.Body)
					return
				}
				// Or the server waits for more of the body before it answers.
				w.Header().Set("Connection", "close")
				c.answer(w, r)
				answered <- struct{}{}
			})
			r := newRig(t, 64<<20, 64<<10, n)
			cp, _ := r.accepting(32 << 20)
			p := r.producer(true)
			al := r.allocation(p, pdid.New(9), []*node{n}, nil)
			require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, api.Handoff_builder{Allocation: al}.Build()).StatusCode)
			<-answered
			if c.answer != nil {
				// Until the answer has reached the delivery.
				h := r.proxy.heldOf(mustLamina(t, al))
				require.Eventually(t, func() bool {
					h.mu.Lock()
					defer h.mu.Unlock()
					return h.sending == nil
				}, patience, time.Millisecond)
			}
			r.quiet(al)
			r.proxy.sweep(t.Context())
			_, failures := cp.reported()
			require.Equal(t, c.lost, len(failures) == 1, "%v", failures)
			require.Nil(t, r.proxy.heldOf(mustLamina(t, al)))
		})
	}
}

// togetherCp answers no failure before `all` of them are being reported.
type togetherCp struct {
	*laminae
	all  int32
	n    atomic.Int32
	open chan struct{}
}

func (c *togetherCp) ReportFailure(ctx context.Context, req *api.LaminaReportFailureRequest, opts ...grpc.CallOption) (*api.Lamina, error) {
	if c.n.Add(1) == c.all {
		close(c.open)
	}
	select {
	case <-c.open:
		return c.laminae.ReportFailure(ctx, req, opts...)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Losses are reported beside each other: a CP that is slow to answer one, up
// to 10 s, does not hold up the others, nor what the sweep lets go (#411).
func TestSweepReportsTogether(t *testing.T) {
	const segments = 3
	n := newNode(t)
	n.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusForbidden)
	})
	r := newRig(t, 64<<20, 64<<10, n)
	cp, _ := r.accepting(32 << 20)
	r.proxy.Laminae = &togetherCp{laminae: cp, all: segments, open: make(chan struct{})}
	p := r.producer(true)
	for range segments {
		al := r.allocation(p, pdid.New(9), []*node{n}, nil)
		require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, api.Handoff_builder{Allocation: al}.Build()).StatusCode)
		h := r.proxy.heldOf(mustLamina(t, al))
		require.Eventually(t, func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.sending == nil
		}, patience, time.Millisecond)
		r.quiet(al)
	}
	r.proxy.sweep(t.Context())
	_, failures := cp.reported()
	require.Len(t, failures, segments)
	require.Empty(t, r.proxy.admitted())
}

// Nothing goes to a node before the producer was told that something is held:
// until then it may go to the node itself, as under `committed`, and two that
// send one segment to one key supersede each other without end (#411).
func TestDeliveryBeginsWithTheAcknowledgement(t *testing.T) {
	n := newNode(t)
	var came atomic.Int32
	h := n.srv.Config.Handler
	n.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		came.Add(1)
		h.ServeHTTP(w, r)
	})
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	open := r.openPart(p, al, 0, "?1", api.Handoff_builder{Allocation: al}.Build())
	open.body.Write([]byte("abc"))
	r.holds(al, 3)
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, came.Load(), "the producer has not been told")

	open.body.Close()
	require.Equal(t, http.StatusAccepted, open.wait(t, "the request").StatusCode)
	require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 }, patience, 10*time.Millisecond)
	require.EqualValues(t, 1, came.Load())
}

// A segment its producer uploads itself after all is let go at once, whether
// it is being delivered or waits to be: nothing more of it goes to a node, and
// it is neither given up nor LOST, being the producer's (§41.9, #431).
func TestTakenBackIsLetGo(t *testing.T) {
	n := newNode(t)
	sending, ended := make(chan struct{}, 1), make(chan struct{}, 1)
	n.srv.Config.Handler = http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		io.ReadFull(r.Body, make([]byte, 3))
		sending <- struct{}{}
		io.Copy(io.Discard, r.Body)
		ended <- struct{}{}
	})
	r := newRig(t, 64<<20, 64<<10, n)
	cp, _ := r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	other := r.allocation(p, pdid.New(9), []*node{n}, nil)
	hd := api.Handoff_builder{Allocation: al}.Build()
	require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, hd).StatusCode)
	<-sending
	require.Equal(t, http.StatusNoContent, r.handoffPut(p, other, 0, []byte("abc"), false, 0, api.Handoff_builder{Allocation: other}.Build()).StatusCode)

	r.proxy.takenBack([][]byte{al.GetLaminaId(), pdid.New(9).Bytes(), []byte("?")})
	select {
	case <-ended:
	case <-time.After(patience):
		t.Fatal("still being sent")
	}
	require.Nil(t, r.proxy.heldOf(mustLamina(t, al)))
	require.NotNil(t, r.proxy.heldOf(mustLamina(t, other)))
	require.Zero(t, r.proxy.givenUp.Load())
	_, failures := cp.reported()
	require.Empty(t, failures)
	used, _, _ := r.proxy.retained.usage()
	require.EqualValues(t, 1<<20, used, "the other's alone")
}

// allocatingCp answers Allocate with next, once errs are through.
type allocatingCp struct {
	*laminae
	next  *api.Allocation
	errs  []error
	asked []*api.LaminaAllocateRequest
}

func (c *allocatingCp) Allocate(_ context.Context, req *api.LaminaAllocateRequest, _ ...grpc.CallOption) (*api.Allocation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, req)
	if len(c.errs) > 0 {
		err := c.errs[0]
		c.errs = c.errs[1:]
		return nil, err
	}

	return c.next, nil
}

// keyed is a node that has `has` bytes at the first key asked of it, and
// stores what is sent anywhere else, or on from there.
type keyed struct {
	*node
	has int64
}

func newKeyed(t *testing.T, has int64) *keyed {
	k := &keyed{node: newNode(t), has: has}
	k.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if off, _ := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64); r.URL.Path == "/"+key+"-0" && off != k.has {
			w.Header().Set("Upload-Offset", strconv.FormatInt(k.has, 10))
			w.WriteHeader(http.StatusConflict)
			return
		}
		b, _ := io.ReadAll(r.Body)
		k.mu.Lock()
		k.got = append(k.got, seen{method: r.Method, path: r.URL.Path, body: b})
		k.mu.Unlock()
		w.Header().Set("Upload-Complete", "?1")
		w.WriteHeader(http.StatusCreated)
	})

	return k
}

// Bytes of an earlier process at the key: the segment is delivered as a lamina
// of its own, asked for as the producer would, and no attempt has failed. A CP
// that will not, one from before satellites could ask, or a producer that says
// nothing of its process: the segment replaces them, as before. Bytes the
// producer sent itself are gone on from (§12.5, §41.9, #431).
func TestDeliveryBesideAnEarlierProcess(t *testing.T) {
	const own, replaced = "own", "replaced"
	for name, c := range map[string]struct {
		uptime time.Duration
		sent   map[string]int64
		errs   []error
		asked  int
		want   string
		empty  bool
	}{
		"no candidates":        {uptime: time.Second, asked: 1, want: replaced, empty: true},
		"allocated":            {uptime: time.Second, asked: 1, want: own},
		"allocated, CP away":   {uptime: time.Second, errs: []error{status.Error(codes.Unavailable, "away")}, asked: 2, want: own},
		"an old control plane": {uptime: time.Second, errs: []error{status.Error(codes.PermissionDenied, "not something a satellite does")}, asked: 1, want: replaced},
		"at the cap":           {uptime: time.Second, errs: []error{status.Error(codes.ResourceExhausted, "cap")}, asked: 1, want: replaced},
		"an old producer":      {want: replaced},
		"the producer's own":   {uptime: time.Second, sent: map[string]int64{key + "-0": 3}, want: ""},
	} {
		t.Run(name, func(t *testing.T) {
			n := newKeyed(t, 3)
			r := newRig(t, 64<<20, 64<<10, n.node)
			laminae, _ := r.accepting(32 << 20)
			released := make(chan pdid.Id, 1)
			r.proxy.release = func(_ context.Context, id pdid.Id) error { released <- id; return nil }
			p := r.producer(true)
			lamina, other := pdid.New(9), pdid.New(9)
			// The second candidate's key, so that it is another.
			at := func(id pdid.Id) *api.Allocation {
				al := r.allocation(p, id, []*node{n.node, n.node}, nil)
				al.SetCandidates(al.GetCandidates()[1:])
				return al
			}
			cp := &allocatingCp{laminae: laminae, next: at(other), errs: c.errs}
			if c.empty {
				cp.next.SetCandidates(nil)
			}
			laminae.next = at(lamina)
			r.proxy.Laminae = cp
			al := r.allocation(p, lamina, []*node{n.node}, nil)
			al.SetSourceId(pdid.New(8).Bytes())
			hd := api.Handoff_builder{Allocation: al, UptimeMs: c.uptime.Milliseconds(), Sent: c.sent, ResumeTimeoutMs: 5000, AbandonTimeoutMs: 60000}.Build()
			require.Equal(t, http.StatusAccepted, r.handoffPut(p, al, 0, []byte("abcdef"), true, 6, hd).StatusCode)
			require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 }, patience, time.Millisecond)

			got := n.requests()
			require.Len(t, got, 1)
			attempts, failures := laminae.reported()
			require.Empty(t, failures)
			require.Len(t, cp.asked, c.asked)
			h := r.proxy.heldOf(lamina)
			switch c.want {
			case own:
				require.Equal(t, "abcdef", string(got[0].body))
				require.Empty(t, attempts)
				require.Equal(t, other, h.deliversAs())
				require.Equal(t, lamina, <-released, "it is not the holder of the bytes from before")
				req := cp.asked[0]
				require.Equal(t, lamina.Bytes(), req.GetAfter().GetId())
				require.Equal(t, al.GetSourceId(), req.GetSource().GetId())
				require.Equal(t, "e1", req.GetCaptureEpoch())
				require.GreaterOrEqual(t, req.GetUptimeMs(), c.uptime.Milliseconds())
				require.Equal(t, "2026-11-15T00:00:00Z", req.GetDateStarted().AsTime().Format(time.RFC3339))
			case replaced:
				require.Equal(t, "abcdef", string(got[0].body))
				require.Len(t, attempts, 1)
				require.Equal(t, lamina, h.deliversAs())
				if c.empty {
					require.Equal(t, other, <-released, "nothing of it is held")
				}
			default:
				require.Equal(t, "def", string(got[0].body), "on from what it sent")
				require.Empty(t, attempts)
			}
		})
	}
}

// What is delivered as another lamina than the producer handed over is that
// one's in all the satellite says of it, and is taken for no other segment.
func TestDeliveredAsAnotherLamina(t *testing.T) {
	n := newNode(t)
	hold := make(chan struct{})
	n.hold = hold
	t.Cleanup(func() { close(hold) })
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	released := make(chan pdid.Id, 1)
	r.proxy.release = func(_ context.Context, id pdid.Id) error { released <- id; return nil }
	p := r.producer(true)
	al, other := r.allocation(p, pdid.New(9), []*node{n}, nil), r.allocation(p, pdid.New(9), []*node{n}, nil)
	require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, api.Handoff_builder{Allocation: al}.Build()).StatusCode)
	as := mustLamina(t, other)
	r.proxy.heldOf(mustLamina(t, al)).setAs(as)
	require.ElementsMatch(t, [][]byte{al.GetLaminaId(), other.GetLaminaId()}, r.proxy.holding())
	require.True(t, r.proxy.deliveredAs(as, nil))
	require.False(t, r.proxy.deliveredAs(mustLamina(t, al), nil))

	r.proxy.takenBack([][]byte{as.Bytes()})
	require.Empty(t, r.proxy.holding())
	require.Equal(t, as, <-released)
}
