package provision_test

import (
	"context"
	"errors"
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

var lowLight = camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "30", Measured: "19.94"}

func mismatchWarning(d camera.MediaDifference) camera.PresetWarning {
	return camera.PresetWarning{Code: provision.CodeMediaMismatch, Field: d.Field, Requested: d.Expected, Applied: d.Measured, Reason: "the camera's measured media differs from this setting"}
}

func TestMeasuredRateMismatchTriesTheListedAlternative(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS = 30
	var probed []float64
	e.Verifier = measured(func(q camera.MediaRequest) error {
		probed = append(probed, q.Desired.FPS)
		if q.Desired.FPS == 30 {
			return mismatch(lowLight)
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
	require.Equal(t, []camera.PresetWarning{{Code: "preset_adjusted", Field: camera.PresetFieldFPS, Requested: "30", Applied: "25", Reason: "selected an explicitly allowed fallback after measuring fps 19.94 for 30"}}, r.Warnings)
}

func TestMeasuredMismatchOfEveryAlternativeSaysWhy(t *testing.T) {
	q, d, p, e, _ := presetFixture(t, false)
	d.maxFPS = 30
	dark := true
	last := camera.MediaDifference{Field: camera.PresetFieldFPS, Expected: "25", Measured: "19.94"}
	e.Verifier = measured(func(q camera.MediaRequest) error {
		switch {
		case !dark:
			return nil
		case q.Desired.FPS == 30:
			return mismatch(lowLight)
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
	dark = false
	r, err = e.Execute(t.Context(), q, true)
	require.NoError(t, err)
	require.Equal(t, provision.Active, r.Stage)
	require.Len(t, r.Warnings, 1)
	require.Equal(t, "preset_adjusted", r.Warnings[0].Code)
}

func TestOnlyAPureRateMismatchAuthorizesAnAlternative(t *testing.T) {
	codec := camera.MediaDifference{Field: camera.PresetFieldCodec, Expected: "h264", Measured: "hevc"}
	size := camera.MediaDifference{Field: camera.PresetFieldResolution, Expected: "1920x1080", Measured: "640x360"}
	for name, tc := range map[string]struct {
		err  error
		code string
		says []camera.PresetWarning
	}{
		"codec":            {mismatch(codec), "media_mismatch", []camera.PresetWarning{mismatchWarning(codec)}},
		"resolution":       {mismatch(size), "media_mismatch", []camera.PresetWarning{mismatchWarning(size)}},
		"rate and codec":   {mismatch(lowLight, codec), "media_mismatch", []camera.PresetWarning{mismatchWarning(lowLight), mismatchWarning(codec)}},
		"with auth":        {errors.Join(mismatch(lowLight), camera.ErrAuthRequired), "credentials_required", []camera.PresetWarning{mismatchWarning(lowLight)}},
		"with identity":    {errors.Join(mismatch(lowLight), camera.ErrAmbiguousIdentity), "input_required", []camera.PresetWarning{mismatchWarning(lowLight)}},
		"with transport":   {errors.Join(mismatch(lowLight), errors.New("connection reset")), "media_mismatch", []camera.PresetWarning{mismatchWarning(lowLight)}},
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
	e.Verifier = measured(func(camera.MediaRequest) error { return mismatch(lowLight) })
	r, err := e.Execute(t.Context(), q, true)
	require.ErrorIs(t, err, camera.ErrMediaMismatch)
	require.Zero(t, r.CandidateIndex)
	require.Equal(t, 1, p.deploys)
	require.Equal(t, []camera.PresetWarning{mismatchWarning(lowLight)}, r.Warnings)
}
