package producer

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/fmp4"
	catalog "github.com/lesomnus/shale/source"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const proofTimescale = 90_000

// proofController is the CP: it takes one capture's acknowledgment, and
// counts the captures begun, which is what a reconnect would add to.
type proofController struct {
	mu     sync.Mutex
	begun  int
	refuse bool
	proofs []catalog.AppliedProof
}

func (c *proofController) Begin(context.Context, catalog.Application, string) (catalog.ApplyTicket, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.begun++
	return catalog.ApplyTicket{}, status.Error(codes.Unavailable, "no new capture in this fixture")
}

func (c *proofController) Acknowledge(_ context.Context, proof catalog.AppliedProof) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refuse {
		return status.Error(codes.Unavailable, "control plane is away")
	}
	c.proofs = append(c.proofs, proof)
	return nil
}

func (c *proofController) acknowledged() []catalog.AppliedProof {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]catalog.AppliedProof(nil), c.proofs...)
}

// proofFixture feeds one capture's read loop synthetic video in the time the
// video itself takes.
type proofFixture struct {
	t        *testing.T
	p        *Producer
	s        *source
	cp       *proofController
	clock    time.Time
	init     *fmp4.Init
	progress captureProgress
	tick     int64
}

func newProofFixture(t *testing.T, profile catalog.Profile) *proofFixture {
	t.Helper()
	x := &proofFixture{t: t, cp: &proofController{}, clock: time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)}
	p, err := New(Config{StateDir: t.TempDir(), SourceProvider: &catalog.Memory{}, Buffer: 2 << 20, ApplyController: x.cp, Now: func() time.Time { return x.clock }, Log: slog.New(slog.DiscardHandler)})
	require.NoError(t, err)
	spec := catalog.Spec{BindingID: pdid.New(29).String(), SourceID: pdid.New(8).String(), Revision: 1, Alias: "cam", Input: "rtsp://127.0.0.1/cam", Profile: profile}
	revision := catalog.Revision{AssignmentID: pdid.New(28).String(), Generation: 1, Catalog: 1}
	ticket := catalog.ApplyTicket{Application: catalog.Application{Revision: revision, BindingID: spec.BindingID, SourceID: spec.SourceID, SpecRevision: 1}, Sequence: 1, Epoch: strings.Repeat("a", 32)}
	x.p = p
	x.s = &source{cfg: SourceConfig{Alias: "cam", Input: spec.Input}, spec: &spec, catalogRevision: revision, row: api.Source_builder{Id: mustParseID(t, spec.SourceID)}.Build(), ticket: ticket, proofWake: make(chan struct{}, 1)}
	require.NoError(t, p.installSource(x.s))
	x.progress = captureProgress{ticket: ticket}
	// avcC with one SPS and one PPS, which is all a proof asks of it.
	config := []byte{1, 0x42, 0, 0x1e, 0xff, 0xe1, 0, 2, 0x67, 0x42, 1, 0, 2, 0x68, 0xce}
	x.init = &fmp4.Init{Tracks: []*fmp4.Track{{ID: 1, Timescale: proofTimescale, Handler: "vide", Entry: "avc1", Width: profile.Width, Height: profile.Height, Config: config}}}
	require.NotEmpty(t, x.init.Video().ParamSets())
	return x
}

// video feeds d of video, one frame a fragment, a keyframe every gop frames
// beginning with the first.
func (x *proofFixture) video(d time.Duration, fps, gop int) {
	x.t.Helper()
	for i := range int(d.Seconds() * float64(fps)) {
		x.frame(int64(proofTimescale/fps), i%gop == 0)
	}
}

func (x *proofFixture) frame(ticks int64, idr bool) {
	x.clock = x.clock.Add(time.Duration(ticks) * time.Second / proofTimescale)
	x.p.observeApplication(x.s, &x.progress, &Frame{Kind: FrameData, Frames: 1, Ticks: x.tick, VideoTicks: ticks, VideoBytes: 4_000, IDR: idr, Key: idr, VideoValid: true}, x.init)
	x.tick += ticks
}

func (x *proofFixture) proof() *catalog.AppliedProof {
	x.s.mu.Lock()
	defer x.s.mu.Unlock()
	return x.s.proof
}

// acknowledge runs the source's acknowledgment loop until the test ends.
func (x *proofFixture) acknowledge() {
	ctx, cancel := context.WithCancel(x.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		x.p.appliedProofs(ctx, x.s)
	}()
	x.t.Cleanup(func() { cancel(); <-done })
}

var proofProfile = catalog.Profile{Codec: "h264", Width: 1920, Height: 1080, FPS: 25, MaxBitrate: 4_000_000, KeyframeInterval: 2 * time.Second}

// A camera off its profile for longer than any evidence may span, and back on
// it in the same capture, is acknowledged for that capture (#364).
func TestApplicationProofRecoversOnTheSameCapture(t *testing.T) {
	for name, drift := range map[string]func(x *proofFixture){
		"cadence":           func(x *proofFixture) { x.video(3*time.Minute, 30, 60) },
		"keyframe interval": func(x *proofFixture) { x.video(3*time.Minute, 25, 250) },
		"no keyframe":       func(x *proofFixture) { x.video(3*time.Minute, 30, 1<<30) },
	} {
		t.Run(name, func(t *testing.T) {
			x := newProofFixture(t, proofProfile)
			x.acknowledge()
			drift(x)
			require.Nil(t, x.proof(), "off-profile media is not evidence")
			require.Empty(t, x.cp.acknowledged())

			back := x.clock
			ticket := x.s.ticket
			x.video(15*time.Second, 25, 50)
			require.Eventually(t, func() bool { return len(x.cp.acknowledged()) > 0 }, 5*time.Second, 5*time.Millisecond)
			got := x.cp.acknowledged()[0]
			require.Equal(t, ticket, got.ApplyTicket, "the same capture, not a new one")
			require.Zero(t, x.cp.begun, "and no reconnect")
			require.InDelta(t, 25, got.Media.FPS, 0.01)
			require.Equal(t, 2*time.Second, got.Media.KeyframeInterval)
			require.False(t, got.Media.FirstMediaAt.Before(back), "none of the failed windows' media is in the proof")
			require.LessOrEqual(t, got.Media.LastMediaAt.Sub(got.Media.FirstMediaAt), 10*time.Second)
			require.NoError(t, catalog.CheckMedia(proofProfile, got.Media), "what the CP checks again")
		})
	}
}

// Recovery is bounded by a window: the one the return falls in, then as much
// of the next as a proof takes.
func TestApplicationProofRecoversWithinAWindow(t *testing.T) {
	x := newProofFixture(t, proofProfile)
	x.video(61*time.Second, 30, 60)
	back := x.clock
	for x.proof() == nil {
		x.video(2*time.Second, 25, 50)
		require.Less(t, x.clock.Sub(back), 15*time.Second)
	}
}

// A proof the CP has not taken yet is replaced by the media after a drift,
// not left to age out of what the CP accepts.
func TestApplicationProofIsFreshAfterDriftWithoutAcknowledgment(t *testing.T) {
	x := newProofFixture(t, proofProfile)
	x.cp.refuse = true
	x.video(6*time.Second, 25, 50)
	require.NotNil(t, x.proof())
	x.video(2*time.Minute, 30, 60)
	back := x.clock
	x.video(15*time.Second, 25, 50)
	require.False(t, x.proof().Media.FirstMediaAt.Before(back))
}

// Media that never conforms is never acknowledged, whichever window it is in.
func TestApplicationProofNeverConforms(t *testing.T) {
	bitrate := proofProfile
	bitrate.MaxBitrate = 500_000 // The fixture's frames are 800 kbit/s at 25 fps.
	size := proofProfile
	for name, tc := range map[string]struct {
		profile  catalog.Profile
		fps, gop int
		width    int
	}{
		"cadence":           {profile: proofProfile, fps: 30, gop: 60},
		"keyframe interval": {profile: proofProfile, fps: 25, gop: 100},
		"bitrate":           {profile: bitrate, fps: 25, gop: 50},
		"dimensions":        {profile: size, fps: 25, gop: 50, width: 1280},
	} {
		t.Run(name, func(t *testing.T) {
			x := newProofFixture(t, tc.profile)
			if tc.width > 0 {
				x.init.Video().Width = tc.width
			}
			x.acknowledge()
			for range 150 {
				x.video(2*time.Second*time.Duration(max(1, tc.gop/(2*tc.fps))), tc.fps, tc.gop)
				require.Nil(t, x.proof())
			}
			require.Empty(t, x.cp.acknowledged())
		})
	}
}

// A keyframe interval longer than the window is still proven: the keyframe
// that closes a window ends the GOP it measures.
func TestApplicationProofOfLongKeyframeInterval(t *testing.T) {
	for _, interval := range []time.Duration{5 * time.Second, 12 * time.Second} {
		t.Run(interval.String(), func(t *testing.T) {
			profile := proofProfile
			profile.KeyframeInterval = interval
			x := newProofFixture(t, profile)
			gop := int(interval.Seconds()) * 25
			x.video(2*time.Minute, 30, 60)
			require.Nil(t, x.proof())
			x.video(3*interval, 25, gop)
			require.NotNil(t, x.proof())
			require.Equal(t, interval, x.proof().Media.KeyframeInterval)
		})
	}
}

// Conforming media of a capture that is no longer the current one, or that
// has ended, proves nothing.
func TestApplicationProofRefusesStaleEpoch(t *testing.T) {
	for name, stale := range map[string]func(s *source){
		"superseded": func(s *source) { s.ticket.Sequence++; s.ticket.Epoch = strings.Repeat("b", 32) },
		"ended":      func(s *source) { s.attemptEnded = true },
	} {
		t.Run(name, func(t *testing.T) {
			x := newProofFixture(t, proofProfile)
			x.acknowledge()
			x.video(90*time.Second, 30, 60)
			x.s.mu.Lock()
			stale(x.s)
			x.s.mu.Unlock()
			x.video(30*time.Second, 25, 50)
			require.Nil(t, x.proof())
			require.Empty(t, x.cp.acknowledged())
		})
	}
}

// A camera slowed by a dark scene is the camera that was published: its capture
// is acknowledged, live and recorded, and its health says what it delivers
// (#397). With the light back the same capture conforms.
func TestApplicationProofInTheDark(t *testing.T) {
	x := newMediaFixture(t)
	x.video(20*time.Second, 15, 50)
	x.p.acknowledgeProof(t.Context(), x.s)
	require.Len(t, x.cp.acknowledged(), 1)
	got := x.cp.acknowledged()[0].Media
	require.InDelta(t, 15, got.FPS, 0.01)
	require.Greater(t, got.KeyframeInterval, 3*time.Second, "50 frames, as in the light")
	require.True(t, x.s.acknowledged)

	x.run(80*time.Second, 15, 50)
	require.Equal(t, []catalog.MediaState{catalog.MediaMismatch}, x.states())
	x.run(80*time.Second, 25, 50)
	require.Equal(t, []catalog.MediaState{catalog.MediaMismatch, catalog.MediaConforming}, x.states())
	require.Zero(t, x.cp.begun, "no reconnect")
	require.Len(t, x.cp.acknowledged(), 1)
}
