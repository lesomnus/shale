package e2e_test

import (
	"context"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	cameramodel "github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/cameratest"
	"github.com/lesomnus/shale/internal/fmp4"
	"github.com/lesomnus/shale/internal/producer"
)

// latencies watches a source whose camera stamps its frames, and answers how
// old each frame was when a WHEP viewer had the whole of it: from the moment
// the camera began to send it, past what the viewer caught up on joining.
func latencies(t *testing.T, live *api.LiveSource, settle, span time.Duration) []time.Duration {
	t.Helper()
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	require.NoError(t, err)
	defer pc.Close()
	var mu sync.Mutex
	var out []time.Duration
	from := time.Now().Add(settle)
	onVideo(pc, func(p *rtp.Packet, at time.Time, asm *assembler) {
		asm.push(p, at, func(u accessUnit) {
			if !u.whole || u.at.Before(from) {
				return
			}
			for _, n := range u.nals {
				if sent, ok := cameratest.Stamped(n); ok {
					mu.Lock()
					out = append(out, u.at.Sub(sent))
					mu.Unlock()
				}
			}
		})
	})
	_, _, err = offerWhep(pc, live)
	require.NoError(t, err)
	time.Sleep(settle + span)
	mu.Lock()
	defer mu.Unlock()

	return slices.Clone(out)
}

// Live does not wait for what is recorded (§38.7): the same camera, recorded
// in fragments of 200 ms and of a second, reaches a viewer within a few
// frames either way, while what is recorded keeps its fragments. The sources
// named "one" have no live output, by an output option of their own, so
// their viewers get the recording's fragments: what every source did before.
func TestLiveLatency(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg on this host")
	}
	const fps = 25
	cam := cameratest.ServeRTSPCamera(t, cameratest.RTSPOptions{Stamp: true, Profile: cameramodel.MediaProfile{Codec: "h264", Width: 1280, Height: 720, FPS: fps, GOP: 2 * fps, Bitrate: 2_000_000}})
	source := func(alias string, frag time.Duration, one bool) producer.SourceConfig {
		v := producer.SourceConfig{Alias: alias, Input: cam.URL(), Format: "h264", Fps: fps, MaxBitrate: 3_000_000, Fragment: frag, Audio: &producer.AudioConfig{Codec: "none"}}
		if one {
			v.ExtraOutputArgs = []string{"-max_muxing_queue_size", "1024"}
		}

		return v
	}
	aliases := []string{"split-200ms", "split-1s", "one-200ms", "one-1s"}
	c := start(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	admin := c.dial("@acme/admin")
	set, _, p := liveProducer(t, ctx, c, admin,
		source(aliases[0], 200*time.Millisecond, false), source(aliases[1], time.Second, false),
		source(aliases[2], 200*time.Millisecond, true), source(aliases[3], time.Second, true))
	// Live answers once the producer negotiated, which is when its captures
	// start: they have yet to reach the camera.
	require.Eventually(t, func() bool { return cam.Sessions() == len(aliases) }, 30*time.Second, 50*time.Millisecond, "every source's capture reaches the camera")

	resp, err := api.NewSetServiceClient(admin).Live(ctx, api.SetLiveRequest_builder{Ref: api.SetRef_builder{Id: set.GetId()}.Build()}.Build())
	require.NoError(t, err)
	require.Len(t, resp.GetSources(), len(aliases))
	median := map[string]time.Duration{}
	high := map[string]time.Duration{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i, live := range resp.GetSources() {
		wg.Go(func() {
			vs := latencies(t, live, 6*time.Second, 10*time.Second)
			if len(vs) < 5*fps {
				t.Errorf("%s: %d frames", aliases[i], len(vs))
				return
			}
			slices.Sort(vs)
			mu.Lock()
			median[aliases[i]], high[aliases[i]] = vs[len(vs)/2], vs[len(vs)*95/100]
			mu.Unlock()
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for _, a := range aliases {
		t.Logf("%-12s camera to WHEP viewer: median %s, p95 %s", a, median[a].Round(time.Millisecond), high[a].Round(time.Millisecond))
	}
	require.Equal(t, len(aliases), cam.Sessions(), "one connection to the camera for each source, watched or not")
	require.Zero(t, p.Stats().LiveDropped)
	require.Greater(t, median["one-1s"], 700*time.Millisecond, "a fragment of a second is what live waited for")
	for _, a := range aliases[:2] {
		require.Less(t, median[a], 250*time.Millisecond, a)
	}
	require.InDelta(t, median["split-200ms"].Seconds(), median["split-1s"].Seconds(), 0.1, "independent of what is recorded")
}

// What a source with a live output stores is in the recording's fragments,
// not live's, and ends with its index (§38.2); what the relay keeps of it is
// playable from a keyframe on (§39.4).
func TestLiveLatencyLeavesTheRecording(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg on this host")
	}
	c := start(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	admin := c.dial("@acme/admin")
	smallLaminae(t, ctx, c)
	src := producer.DemoSources(1)[0]
	src.Fragment = time.Second
	set, live, _ := liveProducer(t, ctx, c, admin, src)
	_, url := committedLamina(t, ctx, admin, set)
	init, frags := playsOnItsOwn(t, fetch(t, url))
	require.GreaterOrEqual(t, frames(init, frags)/len(frags), 15, "a second to a fragment, or up to a keyframe")

	b, _ := getRecent(t, live.GetRecentUrl(), live.GetViewToken(), "", 200)
	recent, pieces := laminaOf(t, b)
	require.True(t, pieces[0].Key(recent))
	require.Equal(t, init.Bytes, recent.Bytes, "one init segment: a player goes from one to the other")
	require.LessOrEqual(t, frames(recent, pieces)/len(pieces), 2, "live's own fragments")
	require.NotNil(t, recent.Opus())
}

// frames counts the video samples of fragments.
func frames(init *fmp4.Init, frags []*fmp4.Fragment) (n int) {
	for _, f := range frags {
		if v := f.Video(init); v != nil {
			n += len(v.Samples)
		}
	}

	return n
}
