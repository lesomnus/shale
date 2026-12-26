package producer

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/upload"
)

// takingBack keeps what the CP is asked to take back, out of reach the first
// `away` times.
type takingBack struct {
	noLaminae
	mu   sync.Mutex
	away int
	back []string
	told chan struct{}
}

func (c *takingBack) Renew(_ context.Context, req *api.LaminaRenewRequest, _ ...grpc.CallOption) (*api.Allocation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !req.GetTakeBack() {
		return nil, status.Error(codes.Unavailable, "no CP")
	}
	if c.away > 0 {
		c.away--
		return nil, status.Error(codes.Unavailable, "no CP")
	}
	c.back = append(c.back, string(req.GetRef().GetId())+" "+string(req.GetAttempt().GetId()))
	close(c.told)

	return &api.Allocation{}, nil
}

// A segment the satellite was offered, and that the producer uploads itself
// for want of a word of what came of it, is said to be the producer's (§41.9,
// #431): the satellite may be recorded as its holder, and hold it even. One
// the satellite says it did not take is the producer's as it is.
func TestOfferedSegmentIsTakenBack(t *testing.T) {
	broken := func(w http.ResponseWriter, _ *http.Request) { hijackClose(w) }
	pass := func(why string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if r.Header.Get(upload.HdrRetain) != "" {
				w.Header().Set(upload.HdrPass, why)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set(storage.HdrUploadComplete, "?1")
			w.WriteHeader(http.StatusCreated)
		}
	}
	for name, c := range map[string]struct {
		satellite http.HandlerFunc
		away      int
		want      []string
	}{
		"no answer":           {broken, 0, []string{"laminae/x attempt"}},
		"no answer, CP away":  {broken, 1, []string{"laminae/x attempt"}},
		"passed, unrecorded":  {pass(upload.PassUnrecorded), 0, []string{"laminae/x attempt"}},
		"passed, never asked": {pass(upload.PassFull), 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			sat := &keeper{srv: httptest.NewServer(c.satellite)}
			t.Cleanup(sat.srv.Close)
			cp := &takingBack{away: c.away, told: make(chan struct{})}
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if c.away > 0 {
					// The upload does not wait for the CP: it is told beside it.
					<-cp.told
				}
				cp.mu.Lock()
				told := len(cp.back)
				cp.mu.Unlock()
				if told != len(c.want) {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				io.Copy(io.Discard, r.Body)
				w.Header().Set(storage.HdrUploadComplete, "?1")
				w.WriteHeader(http.StatusCreated)
			}))
			t.Cleanup(node.Close)
			u := accepting(t, sat, 1<<20)
			u.Laminae = cp
			u.Satellite.via = ViaAuto
			// Straight to the node from now on.
			al := allocationAt(t, node.Listener.Addr().String(), "laminae/x")
			al.GetCandidates()[0].SetAttemptId([]byte("attempt"))
			seg := closedSegment("a segment")
			res := u.Upload(t.Context(), al, seg)
			require.True(t, res.Stored, "%v", res.Err)
			require.True(t, seg.wasPassed(), "it is not offered again")
			require.Equal(t, c.want, cp.back)
		})
	}
}

// A handoff says how long the producer has run and what it sent of the segment
// itself, by which the satellite tells an earlier process's bytes from them
// (§41.9, #431).
func TestHandoffSaysWhoseBytes(t *testing.T) {
	k := &keeper{}
	var hd *api.Handoff
	k.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hd, _ = upload.DecodeHandoff(r.Header.Get(upload.HdrHandoff))
		b, _ := io.ReadAll(r.Body)
		w.Header().Set(upload.HdrAccepted, strconv.Itoa(len(b)))
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(k.srv.Close)
	u := accepting(t, k, 1<<20)
	u.Uptime = func() int64 { return 1234 }
	seg := closedSegment("a segment")
	seg.sent = upload.Sent{"laminae/x": 4, "laminae/another": 9}
	res := u.Upload(t.Context(), allocationAt(t, "127.0.0.1:1", "laminae/x"), seg)
	require.True(t, res.HandedOff, "%+v", res)
	require.EqualValues(t, 1234, hd.GetUptimeMs())
	require.Equal(t, map[string]int64{"laminae/x": 4}, hd.GetSent())
}
