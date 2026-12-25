package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
)

// TestNodeStopFinishesRequests stops a node, as a rolling upgrade does
// (§34.5), under a read and an upload in hand: both end as they would have,
// since the device is there until the last request is, and the node ends
// without an error. It says it is ready only once the CP has answered it.
func TestNodeStopFinishesRequests(t *testing.T) {
	c := start(t)
	ctx := context.Background()
	node, stop := c.startNodeAt("s", filepath.Join(t.TempDir(), "s"), filepath.Join(t.TempDir(), "sink-s"), func(cfg *storage.Config) {
		// Small reads, so the rest of the lamina is still on the device when
		// the node is told to stop.
		cfg.Limits.ReadChunk = 64 << 10
	})
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + node.DataAddr + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()

		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 50*time.Millisecond, "ready once the CP answered a heartbeat")

	conn := c.dial("@acme/admin")
	sets, sources, laminae := api.NewSetServiceClient(conn), api.NewSourceServiceClient(conn), api.NewLaminaServiceClient(conn)
	acme := api.TenantRef_builder{Alias: z.Ptr("acme")}.Build()
	set, err := sets.Add(ctx, api.SetAddRequest_builder{Tenant: acme, Alias: "stop"}.Build())
	require.NoError(t, err)
	src, err := sources.Add(ctx, api.SourceAddRequest_builder{Tenant: acme, Alias: "cam", Set: api.SetRef_builder{Id: set.GetId()}.Build()}.Build())
	require.NoError(t, err)
	neg, err := sets.Negotiate(ctx, api.SetNegotiateRequest_builder{
		Ref:  setRef("stop"),
		Link: api.LinkProfile_builder{Mode: api.UploadMode_UPLOAD_MODE_BUFFERED}.Build(),
		Sources: []*api.SourceProposal{api.SourceProposal_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), Profile: api.SegmentProfile_builder{MaxBitrate: 8_000_000}.Build(),
		}.Build()},
	}.Build())
	require.NoError(t, err)
	dur := time.Duration(neg.GetSources()[0].GetProfile().GetDurationSeconds()) * time.Second

	// Two slots, each with the stopping node as a candidate.
	base := time.Now().Add(-10 * dur).Truncate(time.Second)
	target := func(slot int) (*api.Allocation, *api.Candidate) {
		al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(base.Add(time.Duration(slot) * dur)),
		}.Build())
		require.NoError(t, err)
		for _, cand := range al.GetCandidates() {
			if bytes.Equal(cand.GetSinkId(), node.Sinks()[0].Id.Bytes()) {
				return al, cand
			}
		}
		t.Fatal("the node is no candidate")

		return nil, nil
	}
	upload := func(al *api.Allocation, cand *api.Candidate, body io.Reader, size int) (*http.Response, error) {
		ep := cand.GetEndpoints()[0]
		req, err := http.NewRequest(http.MethodPut, fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), cand.GetLaminaKey()), body)
		if err != nil {
			return nil, err
		}
		started := al.GetDateStarted().AsTime()
		req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
		req.Header.Set(storage.HdrUploadOffset, "0")
		req.Header.Set(storage.HdrUploadComplete, "?1")
		req.Header.Set(storage.HdrDateStarted, started.Format(time.RFC3339Nano))
		req.Header.Set(storage.HdrDateEnded, started.Add(dur).Format(time.RFC3339Nano))
		req.ContentLength = int64(size)

		return http.DefaultClient.Do(req)
	}

	// More than the sockets between the two hold.
	data := make([]byte, 24<<20)
	rand.Read(data)
	al, cand := target(0)
	resp, err := upload(al, cand, bytes.NewReader(data), len(data))
	require.NoError(t, err)
	said, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode, "%s", said)

	var url string
	require.Eventually(t, func() bool {
		tl, err := laminae.Timeline(ctx, api.LaminaTimelineRequest_builder{
			Set: setRef("stop"), DateFrom: al.GetDateStarted(), DateTo: timestamppb.New(al.GetDateStarted().AsTime().Add(dur)), Size: 10,
		}.Build())
		if err != nil {
			return false
		}
		for _, s := range tl.GetSources() {
			for _, o := range s.GetLaminae() {
				url = o.GetUrl()
			}
		}

		return url != ""
	}, 10*time.Second, 100*time.Millisecond, "the lamina is readable")

	read, err := http.Get(url)
	require.NoError(t, err)
	defer read.Body.Close()
	head := make([]byte, 64<<10)
	_, err = io.ReadFull(read.Body, head)
	require.NoError(t, err)

	al, cand = target(1)
	pr, pw := io.Pipe()
	type answer struct {
		code int
		err  error
	}
	put := make(chan answer, 1)
	go func() {
		resp, err := upload(al, cand, pr, 1<<20)
		if err != nil {
			put <- answer{err: err}
			return
		}
		resp.Body.Close()
		put <- answer{code: resp.StatusCode}
	}()
	_, err = pw.Write(data[:512<<10])
	require.NoError(t, err)
	// In hand is what the node has begun, and the write above says only that the
	// client took the bytes. A request the node has not read when it is told to
	// stop is dropped with its connection, as one that comes later is refused.
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(node.Sinks()[0].Path, cand.GetLaminaKey()))

		return err == nil
	}, 10*time.Second, 5*time.Millisecond, "the node has the upload in hand")

	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	// It takes nobody new from here on.
	require.Eventually(t, func() bool {
		c := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		resp, err := c.Get("http://" + node.DataAddr + "/healthz")
		if err == nil {
			resp.Body.Close()
		}

		return err != nil
	}, 3*time.Second, 20*time.Millisecond)

	_, err = pw.Write(data[512<<10 : 1<<20])
	require.NoError(t, err)
	pw.Close()
	a := <-put
	require.NoError(t, a.err)
	require.Equal(t, http.StatusCreated, a.code, "the upload in hand is committed")

	rest, err := io.ReadAll(read.Body)
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, append(head, rest...)), "the read in hand got the whole lamina")
	<-stopped
}
