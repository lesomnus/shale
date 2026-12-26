package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/internal/satellite"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/internal/upload"
)

// handed is a producer's part under `retain: accepted`, played by the test: a
// producer adopted and assigned to a satellite, whose process is over.
type handed struct {
	c       *cluster
	sat     *satellite.Satellite
	id      string
	set     *api.Set
	src     []byte
	laminae api.LaminaServiceClient
}

func (c *cluster) handed(ctx context.Context) *handed {
	c.t.Helper()
	sat, _ := c.startSatelliteWith("sat", filepath.Join(c.t.TempDir(), "sat"), nil)
	pctx, stop := context.WithCancel(ctx)
	defer stop()
	_, set, row := c.recordRetaining(pctx, "handed", producer.ViaSatellite, producer.RetainCommitted)
	id, err := pdid.From(row.GetId())
	require.NoError(c.t, err)
	h := &handed{c: c, sat: sat, id: id.String(), set: set}
	rows := api.NewProducerServiceClient(c.dial("@acme/admin"))
	require.Eventually(c.t, func() bool {
		v, err := rows.Get(ctx, api.ProducerGetRequest_builder{Ref: api.ProducerRef_builder{Id: row.GetId()}.Build()}.Build())
		return err == nil && string(v.GetSatellite().GetId()) == string(sat.Id().Bytes()) && len(c.laminaeOf(ctx, set)) > 0
	}, 60*time.Second, 200*time.Millisecond, "the producer has its satellite")
	h.src = c.laminaeOf(ctx, set)[0].GetSource().GetId()
	h.laminae = api.NewLaminaServiceClient(c.dial(h.id))

	return h
}

func (h *handed) allocate(ctx context.Context, at time.Time) *api.Allocation {
	h.c.t.Helper()
	al, err := h.laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{Source: api.SourceRef_builder{Id: h.src}.Build(), DateStarted: timestamppb.New(at)}.Build())
	require.NoError(h.c.t, err)
	require.NotEmpty(h.c.t, al.GetCandidates())

	return al
}

// put is one request of a segment at base; a handoff makes it one to the
// satellite.
func (h *handed) put(base string, al *api.Allocation, body []byte, complete bool, hd *api.Handoff) *http.Response {
	t := h.c.t
	t.Helper()
	cand := al.GetCandidates()[0]
	req, err := http.NewRequest(http.MethodPut, base+"/"+cand.GetLaminaKey(), bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	req.Header.Set(upload.HdrProducer, h.id)
	req.Header.Set(storage.HdrUploadOffset, "0")
	req.Header.Set(storage.HdrDateStarted, al.GetDateStarted().AsTime().Format(time.RFC3339Nano))
	req.Header.Set(storage.HdrUploadComplete, "?0")
	if complete {
		req.Header.Set(storage.HdrUploadComplete, "?1")
		req.Header.Set(storage.HdrUploadLength, strconv.Itoa(len(body)))
		req.Header.Set(storage.HdrDateEnded, al.GetDateStarted().AsTime().Add(30*time.Second).Format(time.RFC3339Nano))
	}
	if hd != nil {
		v, err := upload.EncodeHandoff(hd)
		require.NoError(t, err)
		req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
		req.Header.Set(upload.HdrHandoff, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	return resp
}

func (h *handed) lamina(ctx context.Context, id []byte) *api.Lamina {
	h.c.t.Helper()
	return untilOK(h.c.t, func() (*api.Lamina, error) {
		return api.NewLaminaServiceClient(h.c.dial("@acme/admin")).Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: id}.Build()}.Build())
	})
}

// A satellite holds the start of a segment and delivers it; that it does never
// reached the producer, which cannot reach the satellite any more either and
// uploads the segment itself (§41.9, #431). The satellite is told and lets it
// go, and the lamina is stored once, by the attempt the producer uploads with.
func TestSatelliteLetsGoOfWhatTheProducerUploads(t *testing.T) {
	c := start(t, noBuiltInSatellite)
	ctx := t.Context()
	h := c.handed(ctx)
	started := time.Now().Add(-time.Hour)
	al := h.allocate(ctx, started)
	body := make([]byte, 3_000_000)
	rand.Read(body)

	// The way to the satellite takes the first part there, and breaks before
	// the answer is back; nothing gets through it after that.
	took, held := make(chan int, 1), 0
	var broken atomic.Bool
	way := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !broken.Swap(true) {
			req := r.Clone(r.Context())
			req.RequestURI = ""
			req.URL.Scheme, req.URL.Host = "http", h.sat.Addr
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
				held = len(h.sat.Held())
				took <- resp.StatusCode
			}
		}
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
	}))
	t.Cleanup(way.Close)
	link := producer.NewSatelliteLink(producer.ViaAuto, true, slog.Default())
	id, err := pdid.Parse(h.id)
	require.NoError(t, err)
	link.SetProducer(id)
	link.Set(api.SatelliteAssignment_builder{
		SatelliteId: h.sat.Id().Bytes(), Accept: true, DateExpired: timestamppb.New(time.Now().Add(time.Hour)),
		Endpoints: []*api.Endpoint{api.Endpoint_builder{Scheme: "http", Host: "127.0.0.1", Port: int32(way.Listener.Addr().(*net.TCPAddr).Port)}.Build()},
	}.Build())
	up := &producer.Uploader{Cfg: producer.UploadConfig{ResumeTimeout: 20 * time.Second}, Laminae: h.laminae, Log: slog.Default(), Accepted: true, Satellite: link}
	seg := producer.NewSegment(started, body[:1_500_000])
	done := make(chan producer.Result, 1)
	go func() { done <- up.Upload(ctx, al, seg) }()
	require.Equal(t, http.StatusNoContent, <-took, "what the producer does not get to hear")
	require.Equal(t, 1, held)
	require.Eventually(t, func() bool { return len(h.sat.Held()) == 0 }, 10*time.Second, 50*time.Millisecond, "the satellite lets it go, with the segment still being recorded")
	seg.Write(body[1_500_000:])
	seg.Close(started.Add(30 * time.Second))
	res := <-done
	require.True(t, res.Stored, "%v", res.Err)

	require.Eventually(t, func() bool {
		return h.lamina(ctx, al.GetLaminaId()).GetState() == api.LaminaState_LAMINA_STATE_COMMITTED
	}, 10*time.Second, 50*time.Millisecond)
	o := h.lamina(ctx, al.GetLaminaId())
	require.False(t, o.GetIncomplete())
	require.EqualValues(t, len(body), o.GetSize())
	require.Empty(t, o.GetSatellite().GetId())
	for _, a := range c.attemptsOf(ctx, o) {
		if string(a.GetId()) == string(al.GetCandidates()[0].GetAttemptId()) {
			require.Equal(t, api.AttemptState_ATTEMPT_STATE_STORED, a.GetState(), a.GetFailureReason())
		}
	}
	_, _, givenUp, _ := h.sat.Accepted()
	require.Zero(t, givenUp)
}

// A satellite that finds an earlier process's bytes at the key it is to send
// a segment to has the segment allocated a lamina of its own, in the
// producer's name and as the producer would (§12.5, §41.9, #431): what was
// recorded before the restart stays. Of a producer that does not say how long
// its process has run, the segment replaces it, as before.
func TestSatelliteDeliversBesideAnEarlierProcess(t *testing.T) {
	c := start(t, noBuiltInSatellite)
	ctx := t.Context()
	h := c.handed(ctx)
	old, body := make([]byte, 100_000), make([]byte, 2_000_000)
	rand.Read(old)
	rand.Read(body)
	for i, up := range []time.Duration{time.Second, 0} {
		started := time.Now().Add(-time.Duration(i+1) * time.Hour).Truncate(time.Millisecond)
		al := h.allocate(ctx, started)
		node := upload.EndpointURL(al.GetCandidates()[0].GetEndpoints()[0])
		require.Equal(t, http.StatusNoContent, h.put(node, al, old, false, nil).StatusCode, "from before the restart")
		known := map[string]bool{}
		for _, o := range c.laminaeOf(ctx, h.set) {
			known[string(o.GetId())] = true
		}

		resp := h.put("http://"+h.sat.Addr, al, body, true, api.Handoff_builder{Allocation: al, UptimeMs: up.Milliseconds()}.Build())
		require.Equal(t, http.StatusAccepted, resp.StatusCode)
		var stored *api.Lamina
		require.Eventually(t, func() bool {
			for _, o := range c.laminaeOf(ctx, h.set) {
				if o.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED && o.GetSize() == int64(len(body)) && (!known[string(o.GetId())] || string(o.GetId()) == string(al.GetLaminaId())) {
					stored = o
				}
			}
			return stored != nil
		}, 30*time.Second, 100*time.Millisecond)
		first := h.lamina(ctx, al.GetLaminaId())
		if up == 0 {
			require.Equal(t, al.GetLaminaId(), stored.GetId())
			continue
		}
		require.NotEqual(t, al.GetLaminaId(), stored.GetId())
		require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, first.GetState(), "its node makes an incomplete lamina of it")
		for _, a := range c.attemptsOf(ctx, first) {
			require.Equal(t, api.AttemptState_ATTEMPT_STATE_ALLOCATED, a.GetState(), "nothing failed: %s", a.GetFailureReason())
		}
		require.Equal(t, h.sat.Id().Bytes(), stored.GetSatellite().GetId())
		require.Equal(t, started.UTC(), stored.GetDateStarted().AsTime())
		require.Eventually(t, func() bool { return len(h.lamina(ctx, al.GetLaminaId()).GetSatellite().GetId()) == 0 }, 10*time.Second, 50*time.Millisecond, "the satellite is not the holder of what it does not hold")
		require.Empty(t, h.sat.Held())
	}
}
