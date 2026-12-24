package provision

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/lesomnus/shale/camera"
)

// CodeMediaMismatch is both the code of a run whose measured media is not what
// was asked and the code of the warnings that say, for each setting that
// differs, the value expected (Requested) and the value measured (Applied).
const CodeMediaMismatch = "media_mismatch"

// mismatchWarnings replaces what warnings say of an earlier media check with
// what err says of the last one. An interrupted check measured nothing new.
func mismatchWarnings(warnings []camera.PresetWarning, err error) []camera.PresetWarning {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return warnings
	}
	drop := func(w camera.PresetWarning) bool { return w.Code == CodeMediaMismatch }
	if slices.ContainsFunc(warnings, drop) {
		warnings = slices.DeleteFunc(slices.Clone(warnings), drop)
	}
	var mismatch *camera.MediaMismatchError
	if !errors.As(err, &mismatch) {
		return warnings
	}
	for _, d := range mismatch.Differences {
		warnings = append(warnings, camera.PresetWarning{Code: CodeMediaMismatch, Field: d.Field, Requested: d.Expected, Applied: d.Measured, Reason: "the camera's measured media differs from this setting"})
	}
	return warnings
}

// nextAfterMismatch selects the preset's next alternative when a media check
// measured the selected candidate and found only rates the camera accepted but
// does not deliver. Every other failure, alone or joined to a mismatch, and
// every other kind of difference keeps the candidate: authentication, identity
// and transport never authorize a downgrade, and a stream of another codec or
// resolution than the camera read back is not one to publish under a lower
// setting. A run that journaled its publication keeps what it declared.
func (e *Engine) nextAfterMismatch(ctx context.Context, r *Run, err error) (bool, error) {
	if e.Reconcile != nil {
		return false, nil // a repair puts back the published profile, not another
	}
	var mismatch *camera.MediaMismatchError
	if !r.Request.UsePreset || r.Preset == nil || r.DeploymentProfile != nil || r.Binding.DeploymentID != "" || !errors.As(err, &mismatch) || !mismatch.RatesOnly() {
		return false, nil
	}
	if !onlyLeaves(err, func(err error) bool { _, ok := err.(*camera.MediaMismatchError); return ok }) {
		return false, nil
	}
	candidates, ce := r.Preset.Candidates()
	if ce != nil {
		return false, ce
	}
	if r.CandidateIndex+1 >= len(candidates) {
		return false, nil
	}
	reason := "selected an explicitly allowed fallback after measuring"
	for i, d := range mismatch.Differences {
		if i > 0 {
			reason += ","
		}
		reason += " " + strings.TrimPrefix(d.Field, "video.") + " " + d.Measured + " for " + d.Expected
	}
	if se := e.selectCandidate(ctx, r, candidates, r.CandidateIndex+1, reason); se != nil {
		return false, se
	}
	return true, nil
}
