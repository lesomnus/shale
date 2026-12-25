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

// TestIncompleteIsReplaced is a producer that comes back to a lamina its
// node closed without the tail (§12.5, §15): asked for again by the segment's
// own start, the CP gives it attempts for the same lamina, and the whole segment replaces the truncated
// one, here on the deployment's one sink. The node closes a live upload at
// once when it runs over max_length, as it does after abandon_timeout.
func TestIncompleteIsReplaced(t *testing.T) {
	c := start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	conn := c.dial("@acme/admin")
	laminae := api.NewLaminaServiceClient(conn)
	set, err := api.NewSetServiceClient(conn).Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "truncated"}.Build())
	require.NoError(t, err)
	src, err := api.NewSourceServiceClient(conn).Add(ctx, api.SourceAddRequest_builder{
		Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "cam", Set: api.SetRef_builder{Id: set.GetId()}.Build(),
		Profile: api.SegmentProfile_builder{MaxBitrate: 2_000_000}.Build(),
	}.Build())
	require.NoError(t, err)
	started := time.Now().Add(-time.Hour)
	al, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(started),
	}.Build())
	require.NoError(t, err)
	require.Len(t, al.GetCandidates(), 1)
	cand := al.GetCandidates()[0]
	ep := cand.GetEndpoints()[0]
	url := fmt.Sprintf("%s://%s:%d/%s", ep.GetScheme(), ep.GetHost(), ep.GetPort(), cand.GetLaminaKey())

	// Chunked, so that the node learns of its length as it comes.
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, io.MultiReader(bytes.NewReader(make([]byte, al.GetMaxLength()+1))))
	require.NoError(t, err)
	req.Header.Set("Authorization", token.Scheme+" "+cand.GetToken())
	req.Header.Set(storage.HdrUploadOffset, "0")
	req.Header.Set(storage.HdrUploadComplete, "?1")
	req.Header.Set(storage.HdrDateStarted, started.UTC().Format(time.RFC3339Nano))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	get := func() *api.Lamina {
		o, err := laminae.Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
		require.NoError(t, err)

		return o
	}
	require.Eventually(t, func() bool { return get().GetIncomplete() }, 10*time.Second, 100*time.Millisecond)

	body := make([]byte, 200_000)
	rand.Read(body)
	seg := producer.NewSegment(started, nil)
	seg.Write(body)
	seg.Close(started.Add(time.Minute))
	up := &producer.Uploader{Cfg: producer.UploadConfig{ResumeTimeout: 5 * time.Second, PlacementRetries: 1}, Laminae: laminae, Log: slog.Default()}
	again, err := laminae.Allocate(ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(started),
	}.Build())
	require.NoError(t, err)
	require.Equal(t, al.GetLaminaId(), again.GetLaminaId())
	res := up.Upload(ctx, again, seg)
	require.True(t, res.Stored, "%v", res.Err)

	require.Eventually(t, func() bool { return !get().GetIncomplete() }, 10*time.Second, 100*time.Millisecond)
	tl, err := laminae.Timeline(ctx, api.LaminaTimelineRequest_builder{
		Set: api.SetRef_builder{Id: set.GetId()}.Build(), DateFrom: timestamppb.New(started.Add(-time.Minute)), DateTo: timestamppb.New(started.Add(time.Hour)), Size: 10,
	}.Build())
	require.NoError(t, err)
	require.Len(t, tl.GetSources()[0].GetLaminae(), 1, "one lamina for the one segment")
	require.Equal(t, body, fetch(t, tl.GetSources()[0].GetLaminae()[0].GetUrl()), "the whole segment")
}
