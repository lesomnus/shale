package producer

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/upload"
)

// restartCP answers the slot's lamina, unless the request names it as
// `after`, and keeps what it was asked.
type restartCP struct {
	api.UnimplementedLaminaServiceServer
	t    *testing.T
	addr string

	mu     sync.Mutex
	asked  []*api.LaminaAllocateRequest
	failed int
}

func (c *restartCP) lamina(id string) *api.Allocation {
	al := allocationAt(c.t, c.addr, "laminae/"+id)
	al.SetLaminaId([]byte(id))
	al.GetCandidates()[0].SetAttemptId([]byte(id))
	al.SetDateExpired(timestamppb.New(time.Now().Add(time.Hour)))

	return al
}

func (c *restartCP) Allocate(_ context.Context, req *api.LaminaAllocateRequest) (*api.Allocation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, req)
	if string(req.GetAfter().GetId()) == "slot" {
		return c.lamina("own"), nil
	}

	return c.lamina("slot"), nil
}

func (c *restartCP) ReportAttempt(context.Context, *api.LaminaReportAttemptRequest) (*api.Attempt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failed++

	return &api.Attempt{}, nil
}

// restartNode holds what an earlier producer sent at laminae/slot, as
// `state` says, and stores what is put anywhere else.
type restartNode struct {
	state string

	mu     sync.Mutex
	stored map[string][]byte
}

func (n *restartNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/laminae/slot" {
		// A node reads nothing of what it refuses whole (§12.5).
		w.Header().Set(storage.HdrUploadOffset, "8192")
		switch n.state {
		case "open":
			if r.Method == http.MethodPut {
				w.WriteHeader(http.StatusConflict)
			}
		case "incomplete":
			w.Header().Set(storage.HdrIncomplete, "?1")
			w.Header().Set(storage.HdrUploadComplete, "?1")
		case "complete":
			w.Header().Set(storage.HdrUploadComplete, "?1")
		}
		return
	}
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	n.mu.Lock()
	n.stored[r.URL.Path] = b
	n.mu.Unlock()
	w.Header().Set(storage.HdrUploadComplete, "?1")
	w.WriteHeader(http.StatusCreated)
}

// A producer that restarted soon after a slot began is answered the slot's
// lamina, and finds at its key what it recorded before (§12.5, §15). That is
// not put away for the segment after it, nor taken for it: the segment gets
// a lamina of its own, named after the first, and no attempt has failed.
func TestSegmentAfterARestartGetsItsOwnLamina(t *testing.T) {
	for _, state := range []string{"open", "incomplete", "complete"} {
		t.Run(state, func(t *testing.T) {
			node := &restartNode{state: state, stored: map[string][]byte{}}
			srv := httptest.NewServer(node)
			defer srv.Close()
			cp := &restartCP{t: t, addr: srv.Listener.Addr().String()}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			gs := grpc.NewServer()
			api.RegisterLaminaServiceServer(gs, cp)
			go gs.Serve(lis)
			defer gs.Stop()
			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer conn.Close()
			p, s, _ := dropRuntime(t)
			p.conn.Store(conn)
			p.cfg.Buffer = 64 << 20
			p.order = []*source{s}
			p.cfg.Now = time.Now
			p.uploader = &Uploader{Cfg: UploadConfig{ResumeTimeout: 5 * time.Second}, Laminae: api.NewLaminaServiceClient(conn), Log: p.log}
			s.pending, s.allocs = nil, map[int64]*api.Allocation{}
			s.row = &api.Source{}
			s.wake = make(chan struct{}, 1)
			seg := segmentOfSize(1 << 20)
			// The look-ahead offers it, before and after.
			slot := s.sched.SlotOf(seg.Started).Unix()
			s.allocs[slot] = cp.lamina("slot")

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); p.uploads(ctx, s) }()
			defer func() { cancel(); <-done }()
			p.enqueue(s, seg)
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.stored == 0 {
					s.allocs[slot] = cp.lamina("slot")
				}
				return s.stored == 1
			}, 20*time.Second, 10*time.Millisecond)

			node.mu.Lock()
			defer node.mu.Unlock()
			require.Len(t, node.stored, 1)
			require.Len(t, node.stored["/laminae/own"], 1<<20)
			cp.mu.Lock()
			defer cp.mu.Unlock()
			require.Len(t, cp.asked, 1)
			require.Empty(t, cp.asked[0].GetLamina().GetId(), "the slot's lamina is not the segment's")
			require.Zero(t, cp.failed)
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, "own", string(s.lastObj), "which the next segment comes after")
		})
	}
}

// What an earlier upload of the segment put at a key is the segment's own,
// also in an upload after it: it goes on from there.
func TestUploadAgainKnowsItsOwnBytes(t *testing.T) {
	var from []string
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		from = append(from, r.Method+" "+r.Header.Get(storage.HdrUploadOffset))
		if r.Header.Get(storage.HdrUploadOffset) != "4096" {
			w.Header().Set(storage.HdrUploadOffset, "4096")
			w.WriteHeader(http.StatusConflict)
			return
		}
		n, _ := io.Copy(io.Discard, r.Body)
		w.Header().Set(storage.HdrUploadOffset, strconv.FormatInt(4096+n, 10))
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	defer node.Close()
	seg := segmentOfSize(1 << 20)
	seg.sent = upload.Sent{"laminae/x": 8192}
	res := testUploader(time.Second).Upload(t.Context(), allocationAt(t, node.Listener.Addr().String(), "laminae/x"), seg)
	require.True(t, res.Stored, "%v", res.Err)
	require.Equal(t, []string{"PUT 0", "PUT 4096"}, from)
}

// A satellite that holds what the producer handed it before it restarted
// (§41.9): growing still, or closed. A node behind it says the same through
// it. The segment is not cut, nor its bytes let go.
func TestAcceptedForeignBytes(t *testing.T) {
	for name, answer := range map[string]func(w http.ResponseWriter){
		"held": func(w http.ResponseWriter) {
			w.Header().Set(upload.HdrAccepted, "4")
			w.WriteHeader(http.StatusConflict)
		},
		"held whole": func(w http.ResponseWriter) {
			w.Header().Set(upload.HdrAccepted, "4")
			w.Header().Set(storage.HdrUploadComplete, "?1")
			w.WriteHeader(http.StatusAccepted)
		},
		"passed": func(w http.ResponseWriter) {
			w.Header().Set(upload.HdrPass, upload.PassFull)
			w.Header().Set(storage.HdrUploadOffset, "4")
			w.WriteHeader(http.StatusConflict)
		},
		"passed whole": func(w http.ResponseWriter) {
			w.Header().Set(upload.HdrPass, upload.PassFull)
			w.Header().Set(storage.HdrUploadOffset, "4")
			w.Header().Set(storage.HdrUploadComplete, "?1")
			w.WriteHeader(http.StatusOK)
		},
	} {
		t.Run(name, func(t *testing.T) {
			sat := &keeper{srv: httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { answer(w) }))}
			t.Cleanup(sat.srv.Close)
			seg := closedSegment("the segment after the restart")
			res := accepting(t, sat, 1<<20).Upload(t.Context(), allocationAt(t, "127.0.0.1:1", "laminae/slot"), seg)
			require.True(t, res.Foreign, "%+v", res)
			require.False(t, res.Stored || res.Cut || res.HandedOff)
			require.Zero(t, seg.Released())
		})
	}
}
