package satellite

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/internal/upload"
)

// How long a test waits for what must happen, on however slow a machine.
const patience = 30 * time.Second

// A segment held under `retain: accepted` has one writer, as a key at a node
// has (§12.2). A producer whose connection broke asks where the satellite
// stands and sends the rest from there, while the old request's bytes are
// still on their way in. None of those is taken twice.
func TestHeldSegmentHasOneWriter(t *testing.T) {
	p := &Proxy{retained: newRetained(64<<20, 0)}
	h := newHeld(pdid.New(9), pdid.New(DomProducer), "k", api.Handoff_builder{}.Build(), 64<<20, time.Now())
	h.charged = 32 << 20
	put := func(off int, body io.Reader) *httptest.ResponseRecorder {
		r := httptest.NewRequest("PUT", "/k", body)
		r.Header.Set("Upload-Offset", strconv.Itoa(off))
		r.Header.Set("Upload-Complete", "?0")
		w := httptest.NewRecorder()
		p.take(w, r, h, h.arrive(w), nil)

		return w
	}
	want := make([]byte, 300)
	for i := range want {
		want[i] = byte(i)
	}

	// The old connection: a hundred bytes in, the rest on its way.
	pr, pw := io.Pipe()
	old := make(chan struct{})
	go func() { defer close(old); put(0, pr) }()
	pw.Write(want[:100])
	require.Eventually(t, func() bool { return h.Len() == 100 }, 5*time.Second, time.Millisecond)
	// The new one goes on from where the satellite says it stands.
	w := put(100, bytes.NewReader(want[100:]))
	t.Logf("the new request: %d, %s accepted", w.Code, w.Header().Get(upload.HdrAccepted))
	// What the old one still had arrives.
	pw.Write(want[100:150])
	pw.Close()
	<-old

	require.NoError(t, h.end(h.arrive(httptest.NewRecorder()), time.Now()))
	got, err := io.ReadAll(h.ReaderFrom(0))
	require.NoError(t, err)
	require.Equal(t, len(want), len(got), "the satellite delivers bytes twice")
	require.Equal(t, want, got)
}

// openPart is a request of a segment under `retain: accepted` whose body the
// test writes; resp answers what became of it, nil when it broke.
type openPart struct {
	body *io.PipeWriter
	resp chan *http.Response
}

func (o openPart) wait(t *testing.T, what string) *http.Response {
	t.Helper()
	select {
	case resp := <-o.resp:
		require.NotNil(t, resp, what)
		return resp
	case <-time.After(patience):
		t.Fatal("timed out: " + what)
		return nil
	}
}

func (r *rig) openPart(p *producer, al *api.Allocation, offset int64, complete string, hd *api.Handoff) openPart {
	r.t.Helper()
	cand := al.GetCandidates()[0]
	pr, pw := io.Pipe()
	req, err := http.NewRequest(http.MethodPut, r.srv.URL+"/"+cand.GetLaminaKey(), pr)
	require.NoError(r.t, err)
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	req.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))
	req.Header.Set("Upload-Complete", complete)
	req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
	if offset == 0 {
		v, err := upload.EncodeHandoff(hd)
		require.NoError(r.t, err)
		req.Header.Set(upload.HdrHandoff, v)
	}
	o := openPart{body: pw, resp: make(chan *http.Response, 1)}
	r.t.Cleanup(func() { pw.Close() })
	go func() {
		resp, err := p.client.Do(req)
		if err != nil {
			o.resp <- nil
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		o.resp <- resp
	}()

	return o
}

func (r *rig) headAccepted(p *producer, al *api.Allocation) *http.Response {
	r.t.Helper()
	req, err := http.NewRequest(http.MethodHead, r.srv.URL+"/"+al.GetLaminaKey(), nil)
	require.NoError(r.t, err)
	req.Header.Set("Authorization", token.Scheme+" "+al.GetCandidates()[0].GetToken())
	req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
	resp, err := p.client.Do(req)
	require.NoError(r.t, err)
	resp.Body.Close()

	return resp
}

func (r *rig) holds(al *api.Allocation, n int64) {
	r.t.Helper()
	require.Eventually(r.t, func() bool {
		h := r.proxy.heldOf(mustLamina(r.t, al))
		return h != nil && h.Len() == n
	}, patience, time.Millisecond)
}

// The older request of a segment, one that completes it with the end of its
// body, does not end it once a newer one took over: what it would close is
// not where the segment ends. It is answered then, not when its body ends.
func TestAcceptedOlderRequestDoesNotEndTheSegment(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	hd := api.Handoff_builder{Allocation: al}.Build()

	want := make([]byte, 300)
	for i := range want {
		want[i] = byte(i)
	}
	older := r.openPart(p, al, 0, "?1", hd)
	older.body.Write(want[:100])
	r.holds(al, 100)

	resp := r.handoffPut(p, al, 100, want[100:200], false, 0, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Equal(t, "200", resp.Header.Get(upload.HdrAccepted))
	older.body.Close()
	resp = older.wait(t, "the older request")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Contains(t, []string{"100", "200"}, resp.Header.Get(upload.HdrAccepted), "where the segment stood")
	require.Equal(t, "?0", resp.Header.Get("Upload-Complete"))
	require.False(t, r.proxy.heldOf(mustLamina(t, al)).Closed(), "closed by a request that lost it")

	resp = r.handoffPut(p, al, 200, want[200:], true, 300, nil)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 }, patience, 10*time.Millisecond)
	require.Equal(t, want, n.requests()[0].body)
}

// A request whose body stalls is ended by the one that takes the segment
// over, and gives back its share of the in-flight pool.
func TestAcceptedStalledRequestIsEnded(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	stalled := r.openPart(p, al, 0, "?0", api.Handoff_builder{Allocation: al}.Build())
	stalled.body.Write([]byte("abc"))
	r.holds(al, 3)

	resp := r.handoffPut(p, al, 3, []byte("def"), false, 0, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	resp = stalled.wait(t, "the stalled request")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Eventually(t, func() bool { return r.proxy.pool.used.Load() == 0 }, patience, time.Millisecond)
}

// A request that is having the segment recorded with the CP when a newer one
// arrives is superseded as any other: the newer one does not wait for its
// body, whether the segment is taken then or passed through.
func TestAcceptedSupersededWhileAdmitted(t *testing.T) {
	for name, refused := range map[string]error{"taken": nil, "passed through": errors.New("unreachable")} {
		t.Run(name, func(t *testing.T) {
			n := newNode(t)
			r := newRig(t, 64<<20, 64<<10, n)
			r.accepting(32 << 20)
			asked, answer := make(chan struct{}, 2), make(chan struct{})
			r.proxy.record = func(context.Context, pdid.Id) error {
				asked <- struct{}{}
				<-answer
				return refused
			}
			p := r.producer(true)
			al := r.allocation(p, pdid.New(9), []*node{n}, nil)
			hd := api.Handoff_builder{Allocation: al}.Build()
			older := r.openPart(p, al, 0, "?1", hd)
			<-asked
			first := func() *writer {
				h := r.proxy.heldOf(mustLamina(t, al))
				h.mu.Lock()
				defer h.mu.Unlock()
				return h.newest
			}
			was := first()
			newer := make(chan *http.Response, 1)
			go func() { newer <- r.handoffPut(p, al, 0, []byte("abc"), true, 3, hd) }()
			require.Eventually(t, func() bool { return first() != was }, patience, time.Millisecond)
			close(answer)

			resp := older.wait(t, "the older request")
			if refused != nil || resp.StatusCode != http.StatusAccepted {
				// Taken, it may find the newer one has sent all of it by now.
				require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
			}
			resp = <-newer
			if refused == nil {
				require.Equal(t, http.StatusAccepted, resp.StatusCode)
			} else {
				require.Equal(t, http.StatusCreated, resp.StatusCode)
				require.Equal(t, upload.PassUnrecorded, resp.Header.Get(upload.HdrPass))
			}
			require.Eventually(t, func() bool { return len(n.requests()) == 1 }, patience, time.Millisecond)
			require.Equal(t, []byte("abc"), n.requests()[0].body)
		})
	}
}

// A segment given up of which the producer was never told anything is held is
// the producer's still: its lamina is not reported LOST, and the producer is
// told to go on without the satellite.
func TestAcceptedGivenUpUnacknowledged(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	cp, _ := r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	open := r.openPart(p, al, 0, "?1", api.Handoff_builder{Allocation: al}.Build())
	open.body.Write([]byte("abc"))
	r.holds(al, 3)

	eng := &upload.Uploader{Laminae: cp, Log: r.proxy.Log}
	r.proxy.giveUp(t.Context(), eng, r.proxy.heldOf(mustLamina(t, al)), errors.New("abandoned"))
	require.Equal(t, http.StatusGone, open.wait(t, "the open request").StatusCode)
	_, failures := cp.reported()
	require.Empty(t, failures)
	require.Zero(t, r.proxy.givenUp.Load())
}

// Whatever order requests come, overlap, break and end in, the segment has
// each byte once, and says so of no byte it does not have.
func TestAcceptedOverlappingRequests(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	p := r.producer(true)
	const size = 512 << 10
	want := make([]byte, size)
	for i := range want {
		want[i] = byte(i ^ i>>8 ^ i>>16)
	}
	for range 4 {
		al := r.allocation(p, pdid.New(9), []*node{n}, nil)
		hd := api.Handoff_builder{Allocation: al}.Build()
		handoff, err := upload.EncodeHandoff(hd)
		require.NoError(t, err)
		require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, want[:1], false, 0, hd).StatusCode)

		var done atomic.Bool
		var wg sync.WaitGroup
		for range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				at := int64(1)
				for !done.Load() {
					end := min(at+1+rand.Int64N(128<<10), size)
					// Slow enough to be overtaken in the middle.
					body := &slowReader{b: want[at:end]}
					req, _ := http.NewRequest(http.MethodPut, r.srv.URL+"/"+al.GetLaminaKey(), body)
					req.Header.Set("Authorization", token.Scheme+" "+al.GetCandidates()[0].GetToken())
					req.Header.Set("Upload-Offset", strconv.FormatInt(at, 10))
					req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
					req.Header.Set(upload.HdrHandoff, handoff)
					req.Header.Set("Upload-Complete", "?0")
					if end == size {
						req.Header.Set("Upload-Complete", "?1")
					}
					resp, err := p.client.Do(req)
					if err != nil {
						continue
					}
					resp.Body.Close()
					if v, err := strconv.ParseInt(resp.Header.Get(upload.HdrAccepted), 10, 64); err == nil {
						at = min(v, size)
					}
					if resp.StatusCode == http.StatusAccepted {
						done.Store(true)
					}
					time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		require.Eventually(t, func() bool { return r.proxy.retained.holding(p.id) == 0 }, patience, 10*time.Millisecond)
		got := n.requests()
		require.Len(t, got[len(got)-1].body, size)
		require.True(t, bytes.Equal(want, got[len(got)-1].body))
	}
	require.EqualValues(t, 4, r.proxy.delivered.Load())
}

// slowReader hands its bytes on in pieces, with a pause between.
type slowReader struct{ b []byte }

func (s *slowReader) Read(p []byte) (int, error) {
	if len(s.b) == 0 {
		return 0, io.EOF
	}
	time.Sleep(time.Millisecond)
	n := copy(p[:min(len(p), 8<<10)], s.b)
	s.b = s.b[n:]

	return n, nil
}

// A segment let go while a request is sending it takes nothing more: the
// request ends, told so, rather than have bytes acknowledged that nobody
// holds, or the pool charged for a segment that has left it.
func TestAcceptedLetGoUnderARequest(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	open := r.openPart(p, al, 0, "?0", api.Handoff_builder{Allocation: al}.Build())
	open.body.Write([]byte("abc"))
	r.holds(al, 3)

	r.proxy.finish(r.proxy.heldOf(mustLamina(t, al)), "given up")
	// Past the reservation, had it still been held.
	go func() {
		open.body.Write(bytes.Repeat([]byte("d"), 3<<20))
		open.body.Close()
	}()
	resp := open.wait(t, "the open request")
	require.Equal(t, http.StatusGone, resp.StatusCode)
	require.Empty(t, resp.Header.Get(upload.HdrAccepted), "it holds nothing")
	used, _, _ := r.proxy.retained.usage()
	require.Zero(t, used, "charged for a segment that is gone")
}

// A segment being reported LOST is not taken any further meanwhile.
func TestAcceptedNothingTakenWhileGivenUp(t *testing.T) {
	n := newNode(t)
	r := newRig(t, 64<<20, 64<<10, n)
	cp, _ := r.accepting(32 << 20)
	asked, answer := make(chan struct{}), make(chan struct{})
	r.proxy.Laminae = &slowReport{laminae: cp, asked: asked, answer: answer}
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, api.Handoff_builder{Allocation: al}.Build()).StatusCode)

	stopped := make(chan struct{})
	go func() { defer close(stopped); r.proxy.stop(t.Context()) }()
	<-asked
	resp := r.handoffPut(p, al, 3, []byte("def"), true, 6, nil)
	require.Equal(t, http.StatusGone, resp.StatusCode)
	require.Empty(t, resp.Header.Get(upload.HdrAccepted))
	close(answer)
	<-stopped
	require.EqualValues(t, 1, r.proxy.givenUp.Load())
	require.Nil(t, r.proxy.heldOf(mustLamina(t, al)))
}

type slowReport struct {
	*laminae
	asked, answer chan struct{}
}

func (l *slowReport) ReportFailure(ctx context.Context, req *api.LaminaReportFailureRequest, opts ...grpc.CallOption) (*api.Lamina, error) {
	close(l.asked)
	<-l.answer

	return l.laminae.ReportFailure(ctx, req, opts...)
}

// A satellite that is stopping delivers nothing more, so it takes nothing
// more: a new segment passes through to its node, and one it holds the start
// of is told of no more bytes held.
func TestAcceptedNothingTakenWhileStopping(t *testing.T) {
	// The first node says nothing while the satellite stops: one that has the
	// whole segment by then is where it is, and is rightly answered for.
	n, other := newNode(t), newNode(t)
	n.hold = make(chan struct{})
	t.Cleanup(func() { close(n.hold) })
	r := newRig(t, 64<<20, 64<<10, n, other)
	r.accepting(32 << 20)
	ctx, stop := context.WithCancel(t.Context())
	r.proxy.ctx = ctx
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{n}, nil)
	hd := api.Handoff_builder{Allocation: al}.Build()
	require.Equal(t, http.StatusNoContent, r.handoffPut(p, al, 0, []byte("abc"), false, 0, hd).StatusCode)
	open := r.openPart(p, al, 3, "?1", nil)
	open.body.Write([]byte("def"))
	r.holds(al, 6)
	stop()

	open.body.Close()
	resp := open.wait(t, "the open request")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Empty(t, resp.Header.Get(upload.HdrAccepted))
	resp = r.headAccepted(p, al)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Empty(t, resp.Header.Get(upload.HdrAccepted))

	al = r.allocation(p, pdid.New(9), []*node{other}, nil)
	resp = r.handoffPut(p, al, 0, []byte("abc"), true, 3, api.Handoff_builder{Allocation: al}.Build())
	require.Equal(t, http.StatusCreated, resp.StatusCode, "the node's answer")
	require.Equal(t, upload.PassRefused, resp.Header.Get(upload.HdrPass))
}

// A producer whose 202 did not arrive asks again after the satellite has
// delivered the segment, to another candidate than the one its requests
// name: the satellite still says it took all of it, and takes and delivers
// it no second time.
func TestAcceptedDeliveredOnce(t *testing.T) {
	refusing, taking := newNode(t), newNode(t)
	refusing.answer = func(w http.ResponseWriter) { w.WriteHeader(http.StatusForbidden) }
	r := newRig(t, 64<<20, 64<<10, refusing, taking)
	_, recorded := r.accepting(32 << 20)
	p := r.producer(true)
	al := r.allocation(p, pdid.New(9), []*node{refusing, taking}, nil)
	hd := api.Handoff_builder{Allocation: al}.Build()
	require.Equal(t, http.StatusAccepted, r.handoffPut(p, al, 0, []byte("abcdef"), true, 6, hd).StatusCode)
	require.Eventually(t, func() bool { return r.proxy.delivered.Load() == 1 && len(r.proxy.holding()) == 0 }, patience, 10*time.Millisecond)
	used, _, _ := r.proxy.retained.usage()
	require.Zero(t, used)

	resp := r.headAccepted(p, al)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "6", resp.Header.Get(upload.HdrAccepted))
	require.Equal(t, "?1", resp.Header.Get("Upload-Complete"))
	resp = r.handoffPut(p, al, 0, []byte("abcdef"), true, 6, hd)
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
	require.Equal(t, "6", resp.Header.Get(upload.HdrAccepted))
	require.Len(t, *recorded, 1, "taken again")
	require.Len(t, taking.requests(), 1, "delivered again")
}

// fakeCp is the control plane as a satellite that starts sees it: the calls
// it got, in order.
type fakeCp struct {
	api.UnimplementedSatelliteServiceServer
	mu    sync.Mutex
	calls []string
}

func (c *fakeCp) call(v string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, v)
}

func (c *fakeCp) Heartbeat(context.Context, *api.SatelliteHeartbeatRequest) (*api.SatelliteHeartbeatResponse, error) {
	c.call("heartbeat")
	return &api.SatelliteHeartbeatResponse{}, nil
}

func (c *fakeCp) Accept(context.Context, *api.SatelliteAcceptRequest) (*api.SatelliteAcceptResponse, error) {
	c.call("accept")
	return &api.SatelliteAcceptResponse{}, nil
}

// The CP makes LOST what a satellite held by the first heartbeat of its next
// incarnation, all but what that heartbeat says it holds. So a satellite that
// just started, and serves the producers it remembers, has itself recorded as
// a lamina's holder only after a heartbeat of its own: a lamina recorded
// before it would be taken for one the last process lost.
func TestHolderIsRecordedAfterTheFirstHeartbeat(t *testing.T) {
	cp := &fakeCp{}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	api.RegisterSatelliteServiceServer(srv, cp)
	go srv.Serve(l)
	t.Cleanup(srv.Stop)
	s, err := New(Config{StateDir: t.TempDir(), Dev: true, Cp: "http://" + l.Addr().String()})
	require.NoError(t, err)
	require.NoError(t, s.agent.Init())
	t.Cleanup(s.resetClient)

	require.NoError(t, s.recordHolder(t.Context(), pdid.New(9)))
	require.NoError(t, s.recordHolder(t.Context(), pdid.New(9)))
	require.Equal(t, []string{"heartbeat", "accept", "accept"}, cp.calls)
}
