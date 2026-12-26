package producer

import (
	"bytes"
	"context"
	"io"
	"log/slog"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/upload"
)

// noLaminae is a CP that cannot be reached: an upload that needs it to
// report or reallocate gets no answer.
type noLaminae struct{ api.LaminaServiceClient }

func (noLaminae) ReportAttempt(context.Context, *api.LaminaReportAttemptRequest, ...grpc.CallOption) (*api.Attempt, error) {
	return nil, status.Error(codes.Unavailable, "no CP")
}

func (noLaminae) Reallocate(context.Context, *api.LaminaReallocateRequest, ...grpc.CallOption) (*api.Allocation, error) {
	return nil, status.Error(codes.Unavailable, "no CP")
}

func (noLaminae) Renew(context.Context, *api.LaminaRenewRequest, ...grpc.CallOption) (*api.Allocation, error) {
	return nil, status.Error(codes.Unavailable, "no CP")
}

// allocationAt is an allocation of one candidate on a node at addr.
func allocationAt(t *testing.T, addr, key string) *api.Allocation {
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	n, err := strconv.Atoi(port)
	require.NoError(t, err)

	return api.Allocation_builder{
		LaminaId:  []byte(key),
		LaminaKey: key,
		Candidates: []*api.Candidate{api.Candidate_builder{
			AttemptId: []byte(key),
			Token:     "tok",
			LaminaKey: key,
			Endpoints: []*api.Endpoint{api.Endpoint_builder{Scheme: "http", Host: host, Port: int32(n)}.Build()},
		}.Build()},
	}.Build()
}

// A node that refuses a live upload it is being sent (§13), as one at its
// upload limit does: 503 without reading the body. The answer
// comes while the transport is still sending the segment, which the
// capture goes on writing, and the transport reads on after Do has
// answered; what the request sent is counted as the transport reads it.
// The upload waits out the Retry-After and goes again to the same target,
// which takes it whole.
func TestUploadRefusedMidBody(t *testing.T) {
	var puts atomic.Int32
	var mu sync.Mutex
	var got []byte
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if puts.Add(1) == 1 {
			w.Header().Set(storage.HdrRetryAfter, "1")
			http.Error(w, "at the upload limit", http.StatusServiceUnavailable)
			return
		}
		b, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mu.Lock()
		got = b
		mu.Unlock()
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	defer node.Close()

	seg := NewSegment(time.Now(), []byte("tables"))
	chunk := bytes.Repeat([]byte{0x5a}, 16<<10)
	go func() {
		for range 40 {
			seg.Write(chunk)
			time.Sleep(30 * time.Millisecond)
		}
		seg.Close(time.Now())
	}()

	u := &Uploader{Cfg: UploadConfig{ResumeTimeout: 30 * time.Second}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
	res := u.Upload(context.Background(), allocationAt(t, node.Listener.Addr().String(), "laminae/refused"), seg)
	require.True(t, res.Stored, "%v", res.Err)
	require.Equal(t, 1, res.Attempts, "again on the same target")
	require.Equal(t, int32(2), puts.Load(), "the refused request and the one after its Retry-After")
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, seg.Bytes(), got)
}

// Every source's upload loop calls the producer's one uploader (§16), the
// first calls among them at once: what the configuration leaves out is
// filled in once, and every segment goes.
func TestUploadsAtOnce(t *testing.T) {
	var stored atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		stored.Add(1)
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	defer node.Close()

	u := &Uploader{Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
	const sources = 4
	var wg sync.WaitGroup
	results := make([]Result, sources)
	for i := range sources {
		seg := NewSegment(time.Now(), bytes.Repeat([]byte{byte(i)}, 64<<10))
		seg.Close(time.Now())
		al := allocationAt(t, node.Listener.Addr().String(), "laminae/at-once-"+strconv.Itoa(i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = u.Upload(context.Background(), al, seg)
		}()
	}
	wg.Wait()
	for i, res := range results {
		require.True(t, res.Stored, "source %d: %v", i, res.Err)
	}
	require.Equal(t, int32(sources), stored.Load())
}

// fakeNode keeps an upload's bytes as a node does (§12.2, §12.5): a
// request at another offset than its own is refused with 409 and the
// offset, and the first request with bytes is cut short after `cut` of
// them, answered 503 with what it kept, as a node that stops under it.
type fakeNode struct {
	mu   sync.Mutex
	have []byte
	cut  int
	cuts int
}

func (n *fakeNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Method == http.MethodHead {
		w.Header().Set(storage.HdrUploadOffset, strconv.Itoa(len(n.have)))
		w.WriteHeader(http.StatusOK)
		return
	}
	offset, _ := strconv.Atoi(r.Header.Get(storage.HdrUploadOffset))
	if offset != len(n.have) {
		w.Header().Set(storage.HdrUploadOffset, strconv.Itoa(len(n.have)))
		w.WriteHeader(http.StatusConflict)
		return
	}
	if n.cut > 0 && n.cuts == 0 {
		n.cuts++
		b := make([]byte, n.cut)
		k, _ := io.ReadFull(r.Body, b)
		n.have = append(n.have, b[:k]...)
		w.Header().Set(storage.HdrUploadOffset, strconv.Itoa(len(n.have)))
		w.Header().Set(storage.HdrRetryAfter, "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	b, _ := io.ReadAll(r.Body)
	n.have = append(n.have, b...)
	w.Header().Set(storage.HdrUploadComplete, "?1")
	w.WriteHeader(http.StatusCreated)
}

// A node that cut an upload short has our bytes past the offset we last
// told it: the 409 that says so is ours to carry on from, and the segment
// is stored whole on the same target. Bytes past anything we sent are not
// ours, and end the attempt (§12.5).
func TestUploadResumesPastTheStatedOffset(t *testing.T) {
	seg := NewSegment(time.Now(), nil)
	body := bytes.Repeat([]byte("0123456789abcdef"), 4<<10)
	seg.Write(body)
	seg.Close(time.Now())
	u := &Uploader{Cfg: UploadConfig{ResumeTimeout: 10 * time.Second}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}

	n := &fakeNode{cut: 20_000}
	srv := httptest.NewServer(n)
	defer srv.Close()
	res := u.Upload(context.Background(), allocationAt(t, srv.Listener.Addr().String(), "laminae/cut"), seg)
	require.True(t, res.Stored, "%v", res.Err)
	require.Equal(t, 1, res.Attempts, "the same target")
	require.Equal(t, body, n.have)

	foreign := &fakeNode{have: []byte("an earlier incarnation's")}
	srv = httptest.NewServer(foreign)
	defer srv.Close()
	res = u.Upload(context.Background(), allocationAt(t, srv.Listener.Addr().String(), "laminae/foreign"), seg)
	require.False(t, res.Stored)
	require.Equal(t, "an earlier incarnation's", string(foreign.have), "not continued")
}

func segmentOfSize(n int) *Segment {
	seg := NewSegment(time.Now(), bytes.Repeat([]byte{7}, n))
	seg.Close(time.Now())

	return seg
}

func testUploader(resume time.Duration) *Uploader {
	return &Uploader{Cfg: UploadConfig{ResumeTimeout: resume}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
}

// A node that closed the lamina itself, without the tail (§15), says so with
// Shale-Incomplete, "and the producer must not treat the segment as stored"
// (§12.5), whichever request it answers with it.
func TestUploadIncompleteIsNotStored(t *testing.T) {
	for _, how := range []string{"PUT", "HEAD"} {
		t.Run(how, func(t *testing.T) {
			node := httptest.NewServer(truncatedNode(how))
			defer node.Close()
			seg := segmentOfSize(1 << 20)
			// What the node has, the segment's upload sent before.
			seg.sent = upload.Sent{"laminae/truncated": 4096}
			res := testUploader(time.Second).Upload(t.Context(), allocationAt(t, node.Listener.Addr().String(), "laminae/truncated"), seg)
			require.False(t, res.Stored, "the node holds 4096 bytes of %d and said the lamina is incomplete", 1<<20)
			require.True(t, res.Incomplete)
		})
	}
}

// truncatedNode finalized what it had of an upload, and says so to a PUT, or
// to the HEAD after a PUT that got no answer of its own.
func truncatedNode(how string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPut && how == "HEAD" {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.Header().Set(storage.HdrUploadOffset, "4096")
		w.Header().Set(storage.HdrIncomplete, "?1")
		w.WriteHeader(http.StatusOK)
	}
}

// The whole segment goes to the next candidate (§15), and the node that
// closed the lamina is not reported for it.
func TestUploadIncompleteGoesToTheNextCandidate(t *testing.T) {
	first := httptest.NewServer(truncatedNode("PUT"))
	defer first.Close()
	whole := &fakeNode{}
	second := httptest.NewServer(whole)
	defer second.Close()
	al := allocationAt(t, first.Listener.Addr().String(), "laminae/truncated")
	al.SetCandidates(append(al.GetCandidates(), allocationAt(t, second.Listener.Addr().String(), "laminae/whole").GetCandidates()...))
	cp := &reports{}
	u := testUploader(time.Second)
	u.Laminae = cp
	seg := segmentOfSize(1 << 20)
	seg.sent = upload.Sent{"laminae/truncated": 4096}
	res := u.Upload(t.Context(), al, seg)
	require.True(t, res.Stored, "%v", res.Err)
	require.Equal(t, seg.Bytes(), whole.have, "from its start")
	require.Zero(t, cp.n.Load())
}

// Under `retain: written` the start is gone from here: the segment is cut
// where the node has it, and not counted stored.
func TestUploadIncompleteAfterReleaseIsCut(t *testing.T) {
	node := httptest.NewServer(truncatedNode("PUT"))
	defer node.Close()
	seg := segmentOfSize(1 << 20)
	seg.Release(4096)
	u := testUploader(time.Second)
	u.Written = true
	res := u.Upload(t.Context(), allocationAt(t, node.Listener.Addr().String(), "laminae/truncated"), seg)
	require.False(t, res.Stored)
	require.True(t, res.Cut)
}

// A node that takes the whole body and never answers (its fsync hangs on a
// dying disk) is given up after resume_timeout like one that is silent, and
// so is one that stops reading the body (§13).
func TestUploadSilentNodeIsGivenUp(t *testing.T) {
	for name, reads := range map[string]bool{"never answers": true, "never reads": false} {
		t.Run(name, func(t *testing.T) {
			over := make(chan struct{})
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reads {
					io.Copy(io.Discard, r.Body)
				}
				<-over
			}))
			defer node.Close()
			defer close(over)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			began := time.Now()
			res := testUploader(200*time.Millisecond).Upload(ctx, allocationAt(t, node.Listener.Addr().String(), "laminae/silent"), segmentOfSize(32<<20))
			require.NoError(t, ctx.Err(), "still waiting after %s, resume_timeout is 200ms", time.Since(began))
			require.False(t, res.Stored)
		})
	}
}

// The wait for the capture's next bytes is not the node's silence: a live
// request outlasts resume_timeout however slowly the segment grows.
func TestUploadWaitsForTheCapture(t *testing.T) {
	n := &fakeNode{}
	node := httptest.NewServer(n)
	defer node.Close()
	seg := NewSegment(time.Now(), []byte("tables"))
	go func() {
		for range 3 {
			time.Sleep(600 * time.Millisecond)
			seg.Write([]byte("fragment"))
		}
		seg.Close(time.Now())
	}()
	var puts atomic.Int32
	u := testUploader(300 * time.Millisecond)
	u.Cfg.Client = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		puts.Add(1)
		return http.DefaultTransport.RoundTrip(r)
	})}
	res := u.Upload(t.Context(), allocationAt(t, node.Listener.Addr().String(), "laminae/slow"), seg)
	require.True(t, res.Stored, "%v", res.Err)
	require.Equal(t, int32(1), puts.Load(), "one request")
	require.Equal(t, seg.Bytes(), n.have)
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A node that answers 409 with the very offset the request stated makes no
// progress (§13): it is asked again after a pause, and given up after
// resume_timeout.
func TestUploadConflictWithoutProgress(t *testing.T) {
	var puts atomic.Int64
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		puts.Add(1)
		w.Header().Set(storage.HdrUploadOffset, "0")
		w.WriteHeader(http.StatusConflict)
	}))
	defer node.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	res := testUploader(200*time.Millisecond).Upload(ctx, allocationAt(t, node.Listener.Addr().String(), "laminae/conflict"), segmentOfSize(1<<10))
	require.NoError(t, ctx.Err(), "still at it 50 resume_timeouts later")
	require.False(t, res.Stored)
	require.LessOrEqual(t, puts.Load(), int64(3))
}

// Silence through the satellite may be the node's behind it. `auto` goes to
// the node; with no other way the candidate is given up after
// resume_timeout all the same, rather than waited on for good.
func TestUploadSilenceThroughTheSatellite(t *testing.T) {
	for _, via := range []Via{ViaSatellite, ViaAuto} {
		t.Run(string(via), func(t *testing.T) {
			over := make(chan struct{})
			sat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-over }))
			defer sat.Close()
			defer close(over)
			node := newHost(t)
			link := NewSatelliteLink(via, true, slog.New(slog.DiscardHandler))
			link.Set(assignment((&host{srv: sat}).endpoint(), time.Now().Add(time.Hour)))
			u := testUploader(200 * time.Millisecond)
			u.Satellite = link
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			res := u.Upload(ctx, allocationAt(t, node.srv.Listener.Addr().String(), "laminae/silent"), segmentOfSize(1<<10))
			require.NoError(t, ctx.Err())
			require.Equal(t, via == ViaAuto, res.Stored, "%v", res.Err)
		})
	}
}

// noConn is a connection to a CP that is not there.
func noConn(t *testing.T) *grpc.ClientConn {
	conn, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return conn
}

// uploading runs a source's uploader against one node until the test ends.
func uploading(t *testing.T, buffer int64, h http.Handler) (*Producer, *source) {
	t.Helper()
	node := httptest.NewServer(h)
	t.Cleanup(node.Close)
	p, s, _ := dropRuntime(t)
	p.cfg.Buffer = buffer
	p.order = []*source{s}
	p.cfg.Now = time.Now
	p.uploader = &Uploader{Cfg: UploadConfig{ResumeTimeout: 2 * time.Minute}, Laminae: &failures{}, Log: p.log}
	s.pending = nil
	s.wake = make(chan struct{}, 1)
	al := allocationAt(t, node.Listener.Addr().String(), "laminae/busy")
	al.SetDateExpired(timestamppb.New(time.Now().Add(time.Hour)))
	s.headAlloc = al
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); p.uploads(ctx, s) }()
	t.Cleanup(func() { cancel(); <-done })

	return p, s
}

// The RAM budget bounds what the producer holds (§16) while a node is busy
// too: the oldest segments go, the one being uploaded first, and each is
// counted lost.
func TestBudgetWhileUploading(t *testing.T) {
	const mb = 1 << 20
	p, s := uploading(t, 4*mb, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(storage.HdrRetryAfter, "1")
		http.Error(w, "at the upload limit", http.StatusServiceUnavailable)
	}))
	// The allocation of the first segment is all there is; the drops do not
	// ask for one.
	p.conn.Store(noConn(t))
	for range 40 {
		p.enqueue(s, segmentOfSize(mb))
		require.LessOrEqual(t, p.heldBytes(), p.cfg.Buffer, "at once, not when the upload is over")
	}
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.lost == 36 && s.lostBytes == 36*mb && len(s.pending) == 4
	}, 10*time.Second, 10*time.Millisecond, "the oldest are counted lost, the newest kept")
}

// A source that keeps up is finishing one segment and recording the next: a
// budget those two exceed does not cost it the upload under way.
func TestBudgetSparesAnUploadThatKeepsUp(t *testing.T) {
	const mb = 1 << 20
	begun, taking := make(chan struct{}, 1), make(chan struct{})
	p, s := uploading(t, 2*mb, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		begun <- struct{}{}
		<-taking
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	p.conn.Store(noConn(t))
	p.enqueue(s, segmentOfSize(2*mb))
	<-begun // before that, a segment over the budget is dropped, not spared
	next := NewSegment(time.Now(), bytes.Repeat([]byte{7}, mb))
	p.enqueue(s, next)
	p.enforceBudget()
	close(taking)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.stored == 1
	}, 10*time.Second, 10*time.Millisecond)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Zero(t, s.lost)
}
