package provision

import (
	"math"
	"strings"
	"time"

	"github.com/lesomnus/shale/camera"
)

// Reconcile makes a run put back a recording camera's settings rather than
// enroll the camera (docs/camera-policy.md, "Reconciling drift"). The run reads
// the camera first and writes only what differs from the resolved settings.
// Where nothing does, or what differs is not the settings' to change, it ends
// Canceled with nothing written, nothing published and no capture disturbed.
//
// It never takes a preset's alternative, neither for an unsupported setting nor
// for a measured rate: it restores the published profile or fails.
type Reconcile struct {
	// Approved is the published capture profile: after the planned write the
	// camera must be set to exactly this. A zero field is not known.
	Approved camera.MediaProfile
	// KeyframeInterval is the published one, zero when unknown.
	KeyframeInterval time.Duration
}

// The codes a reconciliation ends with when there was nothing to write.
const (
	// ConfigurationMatches: the camera is set as published, and whatever its
	// media does is not for a settings write to change.
	ConfigurationMatches = "configuration_matches"
	// ConfigurationUnmanaged: the camera is set otherwise than published in a
	// field the pinned settings leave alone.
	ConfigurationUnmanaged = "configuration_unmanaged"
)

// Agrees says whether p, as a camera reports or plans it, is the approved
// profile. What either side does not know is not a difference.
func (c Reconcile) Agrees(p camera.MediaProfile) bool {
	a := c.Approved
	switch {
	case a.Codec != "" && p.Codec != "" && !strings.EqualFold(a.Codec, p.Codec),
		a.Width > 0 && p.Width > 0 && a.Width != p.Width,
		a.Height > 0 && p.Height > 0 && a.Height != p.Height,
		a.FPS > 0 && p.FPS > 0 && a.FPS != p.FPS,
		a.Bitrate > 0 && p.Bitrate > 0 && a.Bitrate != p.Bitrate:
		return false
	}
	if c.KeyframeInterval > 0 && p.GOP > 0 && p.FPS > 0 {
		// The interval was measured where the GOP was set, so it is compared
		// as media is (source.CompareMedia).
		got := time.Duration(float64(p.GOP) / p.FPS * float64(time.Second))
		return got <= c.KeyframeInterval*5/4+50*time.Millisecond
	}
	return true
}

// complete fills what the camera does not report from the approved profile, so
// that the declaration published again is that one.
func (c Reconcile) complete(p camera.MediaProfile) camera.MediaProfile {
	a := c.Approved
	if p.Codec == "" {
		p.Codec = a.Codec
	}
	if p.Width == 0 {
		p.Width = a.Width
	}
	if p.Height == 0 {
		p.Height = a.Height
	}
	if p.FPS == 0 {
		p.FPS = a.FPS
	}
	if p.Bitrate == 0 {
		p.Bitrate = a.Bitrate
	}
	return p
}

// verified holds a repaired camera's media to the tolerance its capture is
// acknowledged with, which is narrower than an enrollment's: publishing what
// the Producer could not acknowledge would only cut the running capture short.
// Its refusal is the same mismatch the verifier's own is, and says as much. As
// there, and as the Producer's, fewer frames than approved are no mismatch: the
// settings are back, and the scene is not theirs.
func (c Reconcile) verified(p camera.MediaProfile) error {
	if c.Approved.FPS <= 0 || p.FPS <= c.Approved.FPS+math.Max(0.5, c.Approved.FPS*0.05) {
		return nil
	}
	return &camera.MediaMismatchError{Differences: []camera.MediaDifference{{Field: camera.PresetFieldFPS, Expected: number(c.Approved.FPS), Measured: number(p.FPS)}}}
}

// stop is the code a run ends with before it writes, empty when it goes on.
func (c Reconcile) stop(r *Run) string {
	if !c.Agrees(r.Plan.After) {
		return ConfigurationUnmanaged
	}
	if len(r.Plan.Changes) == 0 && !r.Wrote() {
		return ConfigurationMatches
	}
	return ""
}

// Wrote says whether the run started a write of the camera's settings. The
// event is saved before the write, so one that was cut off counts.
func (r Run) Wrote() bool {
	for _, e := range r.Events {
		if e.Code == eventApply || e.Code == eventInitialize {
			return true
		}
	}
	return false
}

const (
	eventApply      = "apply_started"
	eventInitialize = "initialization_started"
)
