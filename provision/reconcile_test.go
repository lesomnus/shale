package provision_test

import (
	"context"
	"testing"
	"time"

	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/provision"
	"github.com/stretchr/testify/require"
)

// slowVerifier measures a cadence other than the one the camera is set to.
type slowVerifier struct {
	verifier
	fps float64
}

func (v slowVerifier) Verify(ctx context.Context, q camera.MediaRequest) (camera.VerifiedState, error) {
	out, err := v.verifier.Verify(ctx, q)
	out.Profile.FPS = v.fps
	return out, err
}

func reconcileFixture(t *testing.T, set, approved float64) (provision.Request, *presetDevice, *publisher, *provision.Engine) {
	t.Helper()
	q, d, p, e, _ := presetFixture(t, false)
	q.AllowActivation = false
	d.maxFPS, d.profile.FPS, d.profile.Codec = 60, set, "h264"
	e.Presets = presetProvider(func(context.Context, camera.EnrollmentScope, camera.DeviceHint) (camera.DevicePreset, error) {
		return camera.DevicePreset{Ref: camera.PresetRef{ID: "job/1", Revision: "reconcile-v1"}, Requested: camera.PresetSettings{Video: camera.DesiredState{ProfileToken: "main", Codec: "h264", FPS: 25}}}, nil
	})
	e.Reconcile = &provision.Reconcile{Approved: camera.MediaProfile{Codec: "h264", Width: 1280, Height: 720, FPS: approved, Bitrate: 2_000_000}, KeyframeInterval: 2 * time.Second}
	return q, d, p, e
}

func TestReconcileLeavesAMatchingCameraAlone(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 25, 25)
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Canceled, r.Stage)
	require.Equal(t, provision.ConfigurationMatches, r.Events[len(r.Events)-1].Code)
	require.False(t, r.Wrote())
	require.Zero(t, d.writes)
	require.Zero(t, d.initializationWrites)
	require.Nil(t, r.Verified, "a matching camera is not opened for media either")
	require.Empty(t, p.last.Profile.Codec, "nothing is published")
	require.InDelta(t, 25, r.Plan.Before.FPS, 0, "what it read is kept")
}

func TestReconcileRepairsDifferingSettings(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 30, 25)
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage)
	require.True(t, r.Wrote())
	require.Equal(t, 1, d.writes)
	require.InDelta(t, 25, d.profile.FPS, 0)
	require.InDelta(t, 25, p.last.Profile.FPS, 0)
	require.InDelta(t, 30, r.Plan.Before.FPS, 0)
}

func TestReconcileDoesNotWriteWhatWasNotPublished(t *testing.T) {
	// The settings say nothing of the resolution, which somebody changed.
	q, d, _, e := reconcileFixture(t, 30, 25)
	d.profile.Width, d.profile.Height = 640, 360
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Canceled, r.Stage)
	require.Equal(t, provision.ConfigurationUnmanaged, r.Events[len(r.Events)-1].Code)
	require.Zero(t, d.writes)
}

func TestReconcilePublishesOnlyMediaItsCaptureWouldMeet(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 30, 25)
	e.Verifier = slowVerifier{fps: 27}
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, camera.ErrMediaMismatch)
	require.Equal(t, "media_mismatch", provision.Code(err))
	require.Equal(t, provision.Failed, r.Stage)
	require.Equal(t, []camera.PresetWarning{mismatchWarning(camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "25", Measured: "27"})}, r.Warnings, "said as an enrollment says it")
	require.Equal(t, 1, d.writes)
	require.Empty(t, p.last.Profile.Codec, "the running capture is not replaced")
}

// The settings that somebody changed are put back in the dark too, and the
// scene is told apart from them.
func TestReconcileRepairsInTheDark(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 30, 25)
	e.Verifier = slowVerifier{fps: 19.9}
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage)
	require.Equal(t, 1, d.writes)
	require.InDelta(t, 25, p.last.Profile.FPS, 0)
	require.Len(t, r.Warnings, 1)
	require.Equal(t, provision.CodeMediaRateReduced, r.Warnings[0].Code)
}

// A repair that waited for its capture plans again over what it wrote.
func TestReconcileKeepsWhatItFound(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 30, 25)
	p.notReady = true
	_, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, provision.ErrNotReady)
	p.notReady = false
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, 1, d.writes)
	require.InDelta(t, 25, r.Plan.Before.FPS, 0)
	require.InDelta(t, 30, r.Found.FPS, 0)
	require.Empty(t, r.Found.StreamURI)
}

func TestReconcileNeverTakesAnAlternative(t *testing.T) {
	// Its preset lists none. Even one that did would not be followed.
	alternatives := func(e *provision.Engine) {
		e.Presets = presetProvider(func(context.Context, camera.EnrollmentScope, camera.DeviceHint) (camera.DevicePreset, error) {
			return camera.DevicePreset{Ref: camera.PresetRef{ID: "job/1", Revision: "reconcile-v1"}, Requested: camera.PresetSettings{Video: camera.DesiredState{ProfileToken: "main", Codec: "h264", FPS: 25}}, Fallbacks: []camera.PresetSettings{{Video: camera.DesiredState{FPS: 15}}}}, nil
		})
	}
	t.Run("for a measured rate", func(t *testing.T) {
		q, d, p, e := reconcileFixture(t, 30, 25)
		// Nothing is known to hold a plan back, so the alternative would pass.
		e.Reconcile.Approved = camera.MediaProfile{}
		alternatives(e)
		var probed []float64
		e.Verifier = measured(func(q camera.MediaRequest) error {
			if probed = append(probed, q.Desired.FPS); q.Desired.FPS == 25 {
				return mismatch(camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "25", Measured: "50"})
			}
			return nil
		})
		r, err := e.Execute(t.Context(), q, true)
		require.ErrorIs(t, err, camera.ErrMediaMismatch)
		require.Equal(t, provision.Failed, r.Stage)
		require.Equal(t, []float64{25}, probed)
		require.Zero(t, r.CandidateIndex)
		require.Equal(t, 1, d.writes)
		require.Zero(t, p.deploys)
	})
	t.Run("for an unsupported setting", func(t *testing.T) {
		q, d, p, e := reconcileFixture(t, 15, 25)
		e.Reconcile.Approved = camera.MediaProfile{}
		alternatives(e)
		d.maxFPS = 20
		r, err := e.Execute(t.Context(), q, true)
		require.ErrorIs(t, err, camera.ErrUnsupported)
		require.Zero(t, r.CandidateIndex)
		require.Zero(t, d.writes)
		require.Zero(t, p.deploys)
	})
}

func TestReconcileAgrees(t *testing.T) {
	c := provision.Reconcile{Approved: camera.MediaProfile{Codec: "h264", Width: 1920, Height: 1080, FPS: 25, Bitrate: 2_000_000}, KeyframeInterval: 2 * time.Second}
	same := camera.MediaProfile{Codec: "H264", Width: 1920, Height: 1080, FPS: 25, Bitrate: 2_000_000, GOP: 50}
	require.True(t, c.Agrees(same))
	require.True(t, c.Agrees(camera.MediaProfile{Codec: "h264"}), "what is not known is not a difference")
	for name, edit := range map[string]func(*camera.MediaProfile){
		"codec":      func(p *camera.MediaProfile) { p.Codec = "h265" },
		"width":      func(p *camera.MediaProfile) { p.Width = 1280 },
		"height":     func(p *camera.MediaProfile) { p.Height = 720 },
		"fps":        func(p *camera.MediaProfile) { p.FPS = 30 },
		"bitrate":    func(p *camera.MediaProfile) { p.Bitrate++ },
		"longer gop": func(p *camera.MediaProfile) { p.GOP = 100 },
	} {
		p := same
		edit(&p)
		require.False(t, c.Agrees(p), name)
	}
}

// interrupted applies a write whose answer the run does not live to see.
type interrupted struct {
	*presetDevice
	once bool
}

func (d *interrupted) Apply(ctx context.Context, h camera.DeviceHint, l camera.CredentialLease, p camera.ChangePlan) (camera.CurrentState, error) {
	state, err := d.presetDevice.Apply(ctx, h, l, p)
	if !d.once {
		d.once = true
		return camera.CurrentState{}, context.Canceled
	}
	return state, err
}

func TestReconcileResumesAWriteThatWasCutOff(t *testing.T) {
	q, d, p, e := reconcileFixture(t, 30, 25)
	e.Configurator = &interrupted{presetDevice: d}
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, provision.Pending, r.Stage)
	require.True(t, r.Wrote())
	r, err = e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage, "the camera is as published because the job made it so")
	require.Equal(t, 1, d.writes)
	require.InDelta(t, 25, p.last.Profile.FPS, 0)
}
