package provision_test

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/provision"
	"github.com/stretchr/testify/require"
)

// measured refuses as its function says and otherwise verifies the profile.
type measured func(camera.MediaRequest) error

func (f measured) Verify(ctx context.Context, q camera.MediaRequest) (camera.VerifiedState, error) {
	if err := f(q); err != nil {
		return camera.VerifiedState{}, err
	}
	return verifier{}.Verify(ctx, q)
}

func mismatch(differences ...camera.MediaDifference) error {
	return &camera.MediaMismatchError{Differences: differences}
}

var tooFast = camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "30", Measured: "59.94"}

func mismatchWarning(d camera.MediaDifference) camera.PresetWarning {
	return camera.PresetWarning{Code: provision.CodeMediaMismatch, Field: d.Field, Requested: d.Expected, Applied: d.Measured, Reason: "the camera's measured media differs from this setting"}
}

func TestMeasuredRateExcessTriesTheListedAlternative(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS = 30
	var probed []float64
	e.Verifier = measured(func(q camera.MediaRequest) error {
		probed = append(probed, q.Desired.FPS)
		if q.Desired.FPS == 30 {
			return mismatch(tooFast)
		}
		return nil
	})
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage)
	require.Equal(t, []float64{30, 25}, probed)
	require.Equal(t, 1, r.CandidateIndex)
	require.Equal(t, float64(25), r.Verified.Profile.FPS)
	require.Equal(t, float64(25), p.last.Profile.FPS)
	require.Equal(t, []camera.PresetWarning{{Code: "preset_adjusted", Field: camera.PresetFieldFPS, Requested: "30", Applied: "25", Reason: "selected an explicitly allowed fallback after measuring fps 59.94 for 30"}}, r.Warnings)
}

func TestMeasuredMismatchOfEveryAlternativeSaysWhy(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS = 30
	fast := true
	last := camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "25", Measured: "59.94"}
	e.Verifier = measured(func(q camera.MediaRequest) error {
		switch {
		case !fast:
			return nil
		case q.Desired.FPS == 30:
			return mismatch(tooFast)
		}
		return mismatch(last)
	})
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, camera.ErrMediaMismatch)
	require.Equal(t, "media_mismatch", provision.Code(err))
	require.Equal(t, provision.Failed, r.Stage)
	require.Equal(t, "media_mismatch", r.Events[len(r.Events)-1].Code)
	require.Len(t, r.Warnings, 2)
	require.Equal(t, "preset_adjusted", r.Warnings[0].Code)
	require.Equal(t, mismatchWarning(last), r.Warnings[1])
	require.Zero(t, p.deploys)

	// Another try says it once, and a check that passes says it no more.
	r, err = e.Execute(t.Context(), q, true)
	require.Error(t, err)
	require.Len(t, r.Warnings, 2)
	fast = false
	r, err = e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage)
	require.Len(t, r.Warnings, 1)
	require.Equal(t, "preset_adjusted", r.Warnings[0].Code)
}

func TestOnlyAPureRateExcessAuthorizesAnAlternative(t *testing.T) {
	codec := camera.MediaDifference{Field: camera.PresetFieldCodec, Expected: "h264", Measured: "hevc"}
	size := camera.MediaDifference{Field: camera.PresetFieldResolution, Expected: "1920x1080", Measured: "640x360"}
	for name, tc := range map[string]struct {
		err  error
		code string
		says []camera.PresetWarning
	}{
		"codec":            {mismatch(codec), "media_mismatch", []camera.PresetWarning{mismatchWarning(codec)}},
		"resolution":       {mismatch(size), "media_mismatch", []camera.PresetWarning{mismatchWarning(size)}},
		"rate and codec":   {mismatch(tooFast, codec), "media_mismatch", []camera.PresetWarning{mismatchWarning(tooFast), mismatchWarning(codec)}},
		"with auth":        {errors.Join(mismatch(tooFast), camera.ErrAuthRequired), "credentials_required", []camera.PresetWarning{mismatchWarning(tooFast)}},
		"with identity":    {errors.Join(mismatch(tooFast), camera.ErrAmbiguousIdentity), "input_required", []camera.PresetWarning{mismatchWarning(tooFast)}},
		"with transport":   {errors.Join(mismatch(tooFast), errors.New("connection reset")), "media_mismatch", []camera.PresetWarning{mismatchWarning(tooFast)}},
		"unsaid":           {camera.ErrMediaMismatch, "media_mismatch", nil},
		"incomplete":       {camera.ErrMediaIncomplete, "media_incomplete", nil},
		"undecodable":      {camera.ErrMediaDecode, "media_undecodable", nil},
		"authentication":   {camera.ErrAuthRequired, "credentials_required", nil},
		"transport":        {errors.New("connection refused"), "operation_failed", nil},
		"another identity": {camera.ErrAmbiguousIdentity, "input_required", nil},
	} {
		t.Run(name, func(t *testing.T) {
			q, d, p, e, _ := presetFixture(t, false)
			d.maxFPS = 30
			probes := 0
			e.Verifier = measured(func(camera.MediaRequest) error { probes++; return tc.err })
			r, err := e.Execute(t.Context(), q, true)
			require.Error(t, err)
			require.Equal(t, tc.code, provision.Code(err))
			require.Equal(t, 1, probes)
			require.Zero(t, r.CandidateIndex)
			require.Equal(t, tc.says, r.Warnings)
			require.Zero(t, p.deploys)
		})
	}
}

func TestPublishedRunKeepsItsSettingAfterAMeasuredMismatch(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS, p.notReady = 30, true
	_, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, provision.ErrNotReady)
	e.Verifier = measured(func(camera.MediaRequest) error { return mismatch(tooFast) })
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, camera.ErrMediaMismatch)
	require.Zero(t, r.CandidateIndex)
	require.Equal(t, 1, p.deploys)
	require.Equal(t, []camera.PresetWarning{mismatchWarning(tooFast)}, r.Warnings)
}

// A camera set to 30 fps in a dark room gives 19.94 whatever it is set to, so
// neither that nor its alternatives say anything of what it can do (#397).
func TestSceneLimitedRateKeepsTheRequestedSetting(t *testing.T) {
	for name, fps := range map[string]float64{"below every alternative": 19.94, "enough for an alternative": 26, "a few frames": 4} {
		t.Run(name, func(t *testing.T) {
			q, d, p, e, _ := presetFixture(t, false)
			d.maxFPS = 30
			e.Verifier = slowVerifier{fps: fps}
			r, err := e.Execute(t.Context(), q, true)
			require.NoError(t, err)
			require.Equal(t, provision.Active, r.Stage)
			require.Zero(t, r.CandidateIndex)
			require.Equal(t, 1, d.writes)
			require.InDelta(t, 30, d.profile.FPS, 0, "the camera stays set as asked")
			require.InDelta(t, 30, p.last.Profile.FPS, 0, "and is published so")
			require.InDelta(t, fps, r.Verified.Profile.FPS, 0, "what was measured is told as it is")
			require.Equal(t, []camera.PresetWarning{{Code: provision.CodeMediaRateReduced, Field: camera.PresetFieldFPS, Requested: "30", Applied: strconv.FormatFloat(fps, 'f', -1, 64), Reason: "the camera is set to this rate and delivers less now, as in low light"}}, r.Warnings)
		})
	}
}

func TestSceneLimitedRateIsSaidOfTheLastCheck(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS, p.notReady = 30, true
	e.Verifier = slowVerifier{fps: 19.94}
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, provision.ErrNotReady)
	require.Len(t, r.Warnings, 1)
	e.Verifier = slowVerifier{fps: 24}
	r, err = e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, provision.ErrNotReady)
	require.Len(t, r.Warnings, 1)
	require.Equal(t, "24", r.Warnings[0].Applied)
	e.Verifier, p.notReady = slowVerifier{fps: 29}, false
	r, err = e.Execute(t.Context(), q, true)
	require.NoError(t, err, "a published run goes on in the light as in the dark")
	require.Empty(t, r.Warnings, "29 is 30 as its capture is compared")
	require.Equal(t, 1, p.deploys)
	require.Equal(t, 1, d.writes)
}

// An alternative taken because the camera refused the preferred rate is held to
// the same rule.
func TestSceneLimitedRateOfAnUnsupportedPreference(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS = 25
	e.Verifier = slowVerifier{fps: 12}
	r, err := e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, 1, r.CandidateIndex)
	require.InDelta(t, 25, p.last.Profile.FPS, 0)
	require.Len(t, r.Warnings, 2)
	require.Equal(t, "preset_adjusted", r.Warnings[0].Code)
	require.Equal(t, provision.CodeMediaRateReduced, r.Warnings[1].Code)
	require.Equal(t, "25", r.Warnings[1].Requested)
}
