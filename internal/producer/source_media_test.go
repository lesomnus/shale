package producer

import (
	"context"
	"testing"
	"time"

	catalog "github.com/lesomnus/shale/source"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mediaController is a CP that also takes media reports.
type mediaController struct {
	*proofController
	fail    error
	reports []catalog.MediaReport
}

func (c *mediaController) ReportMedia(_ context.Context, r catalog.MediaReport) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reports = append(c.reports, r)
	return c.fail
}

type mediaFixture struct {
	*proofFixture
	cp *mediaController
}

func newMediaFixture(t *testing.T) *mediaFixture {
	x := newProofFixture(t, proofProfile)
	cp := &mediaController{proofController: x.cp}
	x.p.cfg.ApplyController = cp
	return &mediaFixture{x, cp}
}

// run feeds d of video, and sends what falls due as appliedProofs would.
func (x *mediaFixture) run(d time.Duration, fps, gop int) {
	x.t.Helper()
	for range int(d / (2 * time.Second)) {
		x.video(2*time.Second, fps, gop)
		x.p.acknowledgeProof(x.t.Context(), x.s)
		x.p.reportMedia(x.t.Context(), x.s)
	}
}

func (x *mediaFixture) states() []catalog.MediaState {
	var out []catalog.MediaState
	for _, r := range x.cp.reports {
		out = append(out, r.State)
	}
	return out
}

// Drift after the capture was applied is reported once it lasted, again while
// it lasts, and its end once; the capture itself is never touched (#364).
func TestMediaHealthReportsDriftAfterApplied(t *testing.T) {
	x := newMediaFixture(t)
	x.run(2*time.Minute, 25, 50)
	require.True(t, x.s.acknowledged)
	require.Equal(t, []catalog.MediaState{catalog.MediaConforming}, x.states(), "said once a ticket")

	x.run(50*time.Second, 20, 40)
	require.Len(t, x.cp.reports, 1, "a deviation that has not lasted is not reported")
	x.run(30*time.Second, 20, 40)
	require.Len(t, x.cp.reports, 2)
	got := x.cp.reports[1]
	require.Equal(t, catalog.MediaMismatch, got.State)
	require.Equal(t, x.s.ticket, got.ApplyTicket)
	require.InDelta(t, 20, got.Media.FPS, 0.01)
	x.run(4*time.Minute, 20, 40)
	require.Len(t, x.cp.reports, 2, "repeats are five minutes apart")
	x.run(time.Minute, 20, 40)
	require.Len(t, x.cp.reports, 3)

	x.run(90*time.Second, 25, 50)
	require.Equal(t, []catalog.MediaState{catalog.MediaConforming, catalog.MediaMismatch, catalog.MediaMismatch, catalog.MediaConforming}, x.states())
	require.Zero(t, x.cp.begun, "no reconnect")
}

// A short deviation starts the count over.
func TestMediaHealthIgnoresShortDeviation(t *testing.T) {
	x := newMediaFixture(t)
	x.run(80*time.Second, 25, 50)
	for range 5 {
		x.run(40*time.Second, 30, 60)
		x.run(40*time.Second, 25, 50)
	}
	require.Equal(t, []catalog.MediaState{catalog.MediaConforming}, x.states())
}

// Video without the evidence to measure is not a mismatch.
func TestMediaHealthTellsUnprovenFromMismatch(t *testing.T) {
	x := newMediaFixture(t)
	x.video(2*time.Second, 30, 1<<30)
	for range 40 {
		for range 60 {
			x.frame(proofTimescale/30, false)
		}
		x.p.reportMedia(t.Context(), x.s)
	}
	require.Equal(t, []catalog.MediaState{catalog.MediaUnproven}, x.states())
	require.Zero(t, x.cp.reports[0].Media)
}

// A camera on its profile whose proof the CP keeps refusing is a third thing.
func TestMediaHealthTellsRefusedProof(t *testing.T) {
	x := newMediaFixture(t)
	x.proofFixture.cp.refuse = true
	x.run(80*time.Second, 25, 50)
	require.Equal(t, []catalog.MediaState{catalog.MediaUnacknowledged}, x.states())
	require.InDelta(t, 25, x.cp.reports[0].Media.FPS, 0.01)
}

// What was seen before a pause in the video is not counted into a state.
func TestMediaHealthStartsOverAfterPause(t *testing.T) {
	x := newMediaFixture(t)
	x.run(50*time.Second, 30, 60)
	x.clock = x.clock.Add(5 * time.Minute)
	x.run(50*time.Second, 30, 60)
	require.Empty(t, x.cp.reports)
}

func TestMediaHealthRetriesReport(t *testing.T) {
	for name, tc := range map[string]struct {
		code  codes.Code
		after time.Duration
	}{
		"unavailable": {codes.Unavailable, 30 * time.Second},
		"old CP":      {codes.Unimplemented, time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			x := newMediaFixture(t)
			x.cp.fail = status.Error(tc.code, "no")
			x.run(70*time.Second, 30, 60)
			require.Len(t, x.cp.reports, 1)
			at := x.s.media.next
			require.Equal(t, tc.after, at.Sub(x.cp.reports[0].Media.LastMediaAt).Round(5*time.Second))
			x.run(20*time.Second, 30, 60)
			require.Len(t, x.cp.reports, 1)
		})
	}
}

// A report of a capture that is over is not counted for the next one.
func TestMediaHealthReportOfOldTicket(t *testing.T) {
	x := newMediaFixture(t)
	x.video(70*time.Second, 30, 60)
	require.NotNil(t, x.s.media.due)
	due := x.s.media.due
	x.s.ticket.Epoch = "b"
	x.s.media = mediaWatch{due: due}
	x.p.reportMedia(t.Context(), x.s)
	require.Empty(t, x.s.media.reported)
}
