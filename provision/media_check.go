package provision

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/lesomnus/shale/camera"
)

// CodeMediaMismatch is both the code of a run whose measured media is not what
// was asked and the code of the warnings that say, for each setting that
// differs, the value expected (Requested) and the value measured (Applied).
const CodeMediaMismatch = "media_mismatch"

// CodeMediaRateReduced is the code of the warning of a camera that is set to the
// frame rate asked for (Requested) and was measured delivering less (Applied).
// The run is not failed and takes no alternative for it: a dark scene does that
// to a camera that has the rate, and a lower setting would outlast the dark.
const CodeMediaRateReduced = "media_rate_reduced"

// rateWarning replaces what warnings say of an earlier measured frame rate with
// what the last complete check says of it: something where it is below set, the
// rate the camera read back, by more than its capture is compared with
// (source.CompareMedia).
func rateWarning(warnings []camera.PresetWarning, set, measured float64) []camera.PresetWarning {
	warnings = without(warnings, CodeMediaRateReduced)
	if set <= 0 || measured >= set-math.Max(0.5, set*0.05) {
		return warnings
	}
	return append(warnings, camera.PresetWarning{Code: CodeMediaRateReduced, Field: camera.PresetFieldFPS, Requested: number(set), Applied: number(measured), Reason: "the camera is set to this rate and delivers less now, as in low light"})
}

// without is warnings but those of code; a slice it changes is a copy.
func without(warnings []camera.PresetWarning, code string) []camera.PresetWarning {
	drop := func(w camera.PresetWarning) bool { return w.Code == code }
	if !slices.ContainsFunc(warnings, drop) {
		return warnings
	}
	return slices.DeleteFunc(slices.Clone(warnings), drop)
}

// number is a rate to two decimals, without trailing zeros.
func number(v float64) string {
	return strconv.FormatFloat(math.Round(v*100)/100, 'f', -1, 64)
}

// mismatchWarnings replaces what warnings say of an earlier media check with
// what err says of the last one. An interrupted check measured nothing new.
func mismatchWarnings(warnings []camera.PresetWarning, err error) []camera.PresetWarning {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return warnings
	}
	warnings = without(warnings, CodeMediaMismatch)
	var mismatch *camera.MediaMismatchError
	if !errors.As(err, &mismatch) {
		return warnings
	}
	warnings = without(warnings, CodeMediaRateReduced) // of an earlier check
	for _, d := range mismatch.Differences {
		warnings = append(warnings, camera.PresetWarning{Code: CodeMediaMismatch, Field: d.Field, Requested: d.Expected, Applied: d.Measured, Reason: "the camera's measured media differs from this setting"})
	}
	return warnings
}

// nextAfterMismatch selects the preset's next alternative when a media check
// measured the selected candidate and found only rates above those the camera
// accepted, a rate below them being no mismatch (rateWarning). Every other failure, alone or joined to a mismatch, and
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
