package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
)

// TestForeignBytes is a producer restarting in the middle of a slot
// (§12.5, §15): the node holds part of an upload the earlier incarnation
// sent for the same key. The new one must not continue that file with
// its own bytes, nor put it away: its segment gets a lamina of its own,
// after that one, and the timeline has both.
func TestForeignBytes(t *testing.T) {
	c := start(t)
	ctx := context.Background()
	conn := c.dial("@acme/admin")
	sets := api.NewSetServiceClient(conn)
	sources := api.NewSourceServiceClient(conn)
	laminae := api.NewLaminaServiceClient(conn)

	set, err := sets.Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "foreign"}.Build())
	require.NoError(t, err)
	src, err := sources.Add(ctx, api.SourceAddRequest_builder{
		Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "cam", Set: api.SetRef_builder{Id: set.GetId()}.Build(),
		Profile: api.SegmentProfile_builder{MaxBitrate: 2_000_000}.Build(),
	}.Build())
	require.NoError(t, err)
	started := time.Now().Add(-time.Hour)
	al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(started),
	}.Build())
	require.NoError(t, err)
	cand := al.GetCandidates()[0]
	ep := cand.GetEndpoints()[0]
	url := fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), cand.GetLaminaKey())

	// The earlier incarnation left 100 KB of its own at the key.
	old := make([]byte, 100_000)
	rand.Read(old)
	req, _ := http.NewRequest(http.MethodPut, url, bytes.NewReader(old))
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	req.Header.Set(storage.HdrUploadOffset, "0")
	req.Header.Set(storage.HdrUploadComplete, "?0")
	req.ContentLength = int64(len(old))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)

	// The new incarnation, with the same allocation and its own segment.
	body := make([]byte, 200_000)
	rand.Read(body)
	seg := producer.NewSegment(started, nil)
	seg.Write(body)
	seg.Close(started.Add(time.Minute))
	up := &producer.Uploader{Cfg: producer.UploadConfig{ResumeTimeout: 5 * time.Second, PlacementRetries: 2}, Laminae: laminae, Log: slog.Default(), Mode: api.UploadMode_UPLOAD_MODE_BUFFERED}
	res := up.Upload(ctx, al, seg)
	require.True(t, res.Foreign, "%+v", res)
	require.False(t, res.Stored)
	started = started.Add(time.Second)
	own, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(started), After: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(),
	}.Build())
	require.NoError(t, err)
	require.NotEqual(t, al.GetLaminaId(), own.GetLaminaId())
	res = up.Upload(ctx, own, seg)
	require.True(t, res.Stored, "%v", res.Err)

	require.Eventually(t, func() bool {
		o, err := laminae.Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: own.GetLaminaId()}.Build()}.Build())

		return err == nil && o.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED && o.GetSize() == int64(len(body))
	}, 10*time.Second, 200*time.Millisecond)
	first, err := laminae.Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
	require.NoError(t, err)
	require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, first.GetState(), "the first part's, until its node finalizes it")
	tl, err := laminae.Timeline(ctx, api.LaminaTimelineRequest_builder{
		Set: api.SetRef_builder{Id: set.GetId()}.Build(), DateFrom: timestamppb.New(started.Add(-time.Minute)), DateTo: timestamppb.New(started.Add(time.Hour)), Size: 10,
	}.Build())
	require.NoError(t, err)
	require.Len(t, tl.GetSources()[0].GetLaminae(), 1)
	require.Equal(t, body, fetch(t, tl.GetSources()[0].GetLaminae()[0].GetUrl()), "the new segment, whole")
}
