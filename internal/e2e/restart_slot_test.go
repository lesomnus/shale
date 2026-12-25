package e2e_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/fmp4"
	"github.com/lesomnus/shale/internal/producer"
)

// TestRestartInASlotKeepsBothParts is a producer that dies in the middle of
// a slot and is back within it (§12.5, §15): what it had sent is a lamina,
// incomplete, and what it records next is another, both on the timeline and
// readable, and an export of the time is one file of both. Back at once it is answered the same lamina and finds its earlier
// bytes there; later, the CP tells the two apart by when they begin.
func TestRestartInASlotKeepsBothParts(t *testing.T) {
	sample, err := filepath.Abs(filepath.Join("..", "producer", "testdata", "av.mp4"))
	require.NoError(t, err)
	for name, ran := range map[string]time.Duration{"at once": 2 * time.Second, "later": 6 * time.Second} {
		t.Run(name, func(t *testing.T) {
			c := start(t, func(c *cmd.Config) { c.Export.Enabled = true })
			ctx := context.Background()
			// The node finalizes what it holds seconds after its upload went
			// silent, rather than minutes (§12.6).
			policies := api.NewUploadPolicyServiceClient(c.dialCluster("@cluster/ops"))
			up, err := policies.Add(ctx, api.UploadPolicyAddRequest_builder{
				Alias: "short", Version: 1,
				Bounds: api.UploadBounds_builder{IdleTimeoutDefault: 1, IdleTimeoutMin: 1, AbandonTimeoutDefault: 2, AbandonTimeoutMin: 2}.Build(),
			}.Build())
			require.NoError(t, err)
			_, err = policies.Activate(ctx, api.UploadPolicyActivateRequest_builder{Ref: api.UploadPolicyRef_builder{Id: up.GetId()}.Build()}.Build())
			require.NoError(t, err)

			admin := c.dial("@acme/admin")
			laminae := api.NewLaminaServiceClient(admin)
			set, err := api.NewSetServiceClient(admin).Add(ctx, api.SetAddRequest_builder{Tenant: api.TenantRef_builder{Alias: z.Ptr("acme")}.Build(), Alias: "restart"}.Build())
			require.NoError(t, err)
			state := filepath.Join(t.TempDir(), "producer")
			// run is one life of the producer, a process of its own, which what
			// it answers kills: one that is stopped would finish its segment.
			run := func(loops int) func() {
				cmd := exec.Command(os.Args[0], "-test.run=^TestRestartedProducer$")
				cmd.Env = append(os.Environ(), restartedState+"="+state, "SHALE_TEST_RESTARTED_CP=http://"+c.running.TenantAddr, "SHALE_TEST_RESTARTED_INPUT=raw:"+sample, "SHALE_TEST_RESTARTED_LOOPS="+strconv.Itoa(loops))
				cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
				require.NoError(t, cmd.Start())
				stop := sync.OnceFunc(func() { cmd.Process.Kill(); cmd.Wait() })
				t.Cleanup(stop)

				return stop
			}
			rows := func(states ...api.LaminaState) (out []*api.Lamina) {
				vs, err := laminae.List(ctx, api.LaminaListRequest_builder{
					Filters: []*api.LaminaFilter{api.LaminaFilter_builder{Set: api.SetRef_builder{Id: set.GetId()}.Build()}.Build()}, Size: 100,
				}.Build())
				require.NoError(t, err)
				for _, o := range vs.GetItems() {
					for _, st := range states {
						if o.GetState() == st && !o.GetDateStarted().AsTime().After(time.Now()) {
							out = append(out, o)
						}
					}
				}
				sort.Slice(out, func(i, j int) bool { return out[i].GetDateStarted().AsTime().Before(out[j].GetDateStarted().AsTime()) })

				return out
			}

			stop := run(0)
			adoptProducer(t, ctx, api.NewProducerServiceClient(admin), set)
			// The slot may turn meanwhile, as its phase is the source's id's:
			// it is the segment under way that is to have run so long.
			require.Eventually(t, func() bool {
				under := rows(api.LaminaState_LAMINA_STATE_PENDING)

				return len(under) > 0 && time.Since(under[len(under)-1].GetDateStarted().AsTime()) >= ran
			}, 30*time.Second, 50*time.Millisecond)
			stop()
			run(1)

			var kept []*api.Lamina
			require.Eventually(t, func() bool {
				kept = rows(api.LaminaState_LAMINA_STATE_COMMITTED)
				for len(kept) > 0 && !kept[0].GetIncomplete() {
					kept = kept[1:] // of a slot that turned before the restart
				}

				return len(kept) >= 2 && !kept[1].GetIncomplete()
			}, 90*time.Second, 500*time.Millisecond, "the part before the restart, and the one after")

			tl, err := laminae.Timeline(ctx, api.LaminaTimelineRequest_builder{
				Set: api.SetRef_builder{Id: set.GetId()}.Build(), DateFrom: timestamppb.New(kept[0].GetDateStarted().AsTime().Add(-time.Second)), DateTo: timestamppb.New(time.Now()), Size: 10,
			}.Build())
			require.NoError(t, err)
			seen := map[string]*api.TimelineLamina{}
			for _, v := range tl.GetSources()[0].GetLaminae() {
				seen[string(v.GetLaminaId())] = v
			}
			parts := make([][]byte, 2)
			for i, o := range kept[:2] {
				v := seen[string(o.GetId())]
				require.NotNil(t, v, "on the timeline")
				b := fetch(t, v.GetUrl())
				require.Len(t, b, int(o.GetSize()))
				require.True(t, bytes.Equal(b[4:8], []byte("ftyp")), "each part opens on its own")
				parts[i] = b
			}
			exportedRestart(t, c, laminae, kept[:2], parts)
		})
	}
}

// exportedRestart exports the time of a producer's two parts and holds the
// file to them: every picture of either that a player can decode, the first
// at zero, the second where the producer was back, and none torn.
func exportedRestart(t *testing.T, c *cluster, laminae api.LaminaServiceClient, kept []*api.Lamina, parts [][]byte) {
	t.Helper()
	video := func(b []byte) (n int, length float64) {
		r := fmp4.NewReader(bytes.NewReader(b))
		for {
			u, err := r.Next()
			if err != nil {
				return n, length
			}
			if u.Frag == nil {
				continue
			}
			if v := u.Frag.Video(r.Init()); v != nil {
				n += len(v.Samples)
				length = float64(v.Time+v.Duration()) / float64(r.Init().Video().Timescale)
			}
		}
	}
	before, lasted := video(parts[0])
	after, _ := video(parts[1])
	require.Positive(t, before)
	require.Positive(t, after)

	req := api.LaminaExportRequest_builder{Source: api.SourceRef_builder{Id: kept[0].GetSource().GetId()}.Build(), DateFrom: kept[0].GetDateStarted(), DateTo: kept[1].GetDateEnded()}.Build()
	out, err := laminae.Export(t.Context(), req)
	require.NoError(t, err)
	base := exportHTTPBase(t, c, cmd.SurfaceTenant)
	resp := exportHTTPGet(t, base+out.GetUrl()+"&check=1")
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	file := exportDownload(t, base, out)
	if len(file.Media.Packets) == 0 {
		return // no ffprobe here
	}
	stream, packets := videoExportPackets(t, file.Media)
	require.Len(t, packets, before+after, "the pictures from before the restart, and those after it")
	require.Equal(t, strconv.Itoa(before+after), stream.Frames, "every one decodes")
	at := func(i int) float64 { return exportTime(t, packets[i].DTS) - exportTime(t, packets[0].DTS) }
	away := kept[1].GetDateStarted().AsTime().Sub(kept[0].GetDateStarted().AsTime()).Seconds()
	require.InDelta(t, max(away, lasted), at(before), 0.1, "the restart is where it was on the wall clock")
	require.Less(t, at(before-1), at(before))
}

// restartedState is the state directory of the producer a test runs as a
// process of its own; without it TestRestartedProducer does nothing.
const restartedState = "SHALE_TEST_RESTARTED_STATE"

// TestRestartedProducer is that process, and no test.
func TestRestartedProducer(t *testing.T) {
	state := os.Getenv(restartedState)
	if state == "" {
		t.Skip("run by TestRestartInASlotKeepsBothParts")
	}
	loops, err := strconv.Atoi(os.Getenv("SHALE_TEST_RESTARTED_LOOPS"))
	require.NoError(t, err)
	p, err := producer.New(producer.Config{
		StateDir:          state,
		Cp:                os.Getenv("SHALE_TEST_RESTARTED_CP"),
		Dev:               true,
		Sources:           []producer.SourceConfig{{Alias: "door", Input: os.Getenv("SHALE_TEST_RESTARTED_INPUT"), Fps: 30, MaxBitrate: 2_000_000, Format: "h264", RawLoops: loops}},
		Mode:              api.UploadMode_UPLOAD_MODE_LIVE,
		HeartbeatInterval: time.Second,
		AllocationHorizon: time.Minute,
		IdleTimeout:       time.Second,
		AbandonTimeout:    2 * time.Second,
		Buffer:            64 << 20,
	})
	require.NoError(t, err)
	p.Run(t.Context())
}
