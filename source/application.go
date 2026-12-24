package source

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/lesomnus/payday/pdid"
)

// Application identifies one desired source at one authorized assignment
// generation. Catalog is diagnostic: an unrelated source edit does not replace
// an already running source's incarnation.
type Application struct {
	Scope               Scope
	Revision            Revision
	BindingID, SourceID string
	SpecRevision        int64
}

// ApplyTicket is a server-fenced capture incarnation. Starting an application
// never acknowledges media: only a later proof from that exact new read loop
// may apply it. A process restart always obtains a new ticket.
type ApplyTicket struct {
	Application
	Sequence int64
	Epoch    string
}

func ValidateApplication(a Application) error {
	r, err := normalizeRevision(a.Revision)
	if err != nil || r.AssignmentID == "" || r != a.Revision || a.SpecRevision < 1 || a.SpecRevision > r.Catalog {
		return ErrInvalid
	}
	for _, field := range []struct {
		value  string
		domain pdid.Domain
	}{
		{a.Scope.TenantID, domainTenant}, {a.Scope.SetID, domainSet}, {a.Scope.ProducerID, domainProducer}, {a.Scope.NetworkID, domainNetwork}, {a.BindingID, domainBinding}, {a.SourceID, domainSource},
	} {
		id, err := canonicalID(field.value, field.domain)
		if err != nil || id != field.value {
			return ErrInvalid
		}
	}
	if a.Scope.SiteID != "" {
		id, err := canonicalID(a.Scope.SiteID, domainSite)
		if err != nil || id != a.Scope.SiteID {
			return ErrInvalid
		}
	}
	return nil
}

// MediaProgress describes observed video. Arrival time and media cadence remain
// separate; neither the configured profile nor a running process is evidence.
type MediaProgress struct {
	Codec                     string
	Width, Height             int
	FPS                       float64
	Bitrate                   int64
	KeyframeInterval          time.Duration
	FirstMediaAt, LastMediaAt time.Time
	Frames, Keyframes         int64
}

// AppliedProof contains no endpoint, credential material or worker dependency.
// UsedCredentialRef is the exact lease used by this capture, never a grant.
type AppliedProof struct {
	ApplyTicket
	Media             MediaProgress
	UsedCredentialRef *CredentialRef
}

// ApplyController is the Producer's narrowly authorized execution path, separate
// from provisioning publication. Begin is idempotent for an intent within the
// current starting ticket; old/superseded tickets cannot acknowledge a new run.
type ApplyController interface {
	Begin(context.Context, Application, string) (ApplyTicket, error)
	Acknowledge(context.Context, AppliedProof) error
}

type StopReason string

const (
	StopRemoved      StopReason = "removed"
	StopSuperseded   StopReason = "superseded"
	StopRevoked      StopReason = "revoked"
	StopShutdown     StopReason = "shutdown"
	StopDisconnected StopReason = "disconnected"
)

type StoppedProof struct {
	ApplyTicket
	Reason StopReason
}

// ApplyObserver supports a local, explicitly enabled credential cache without
// tying capture to a concrete provider. Notifications are emitted only by the
// current run owner; a stopped/superseded run cannot re-enable its cache.
type ApplyObserver interface {
	Applied(context.Context, AppliedProof)
	Stopped(context.Context, StoppedProof)
}

// MediaState is what a sustained observation of one capture says of its
// profile. It is the runtime health of a capture, not a proof of it.
type MediaState string

const (
	// MediaMismatch: complete windows keep differing from the profile.
	MediaMismatch MediaState = "mismatch"
	// MediaUnproven: video arrives, but no window of it is complete evidence,
	// as without keyframes. It says nothing of what the camera is set to.
	MediaUnproven MediaState = "unproven"
	// MediaUnacknowledged: the media conforms and its proof is not accepted.
	MediaUnacknowledged MediaState = "unacknowledged"
	// MediaConforming: the media conforms and the capture is applied.
	MediaConforming MediaState = "conforming"
)

// The fields CompareMedia names.
const (
	FieldCodec            = "codec"
	FieldResolution       = "resolution"
	FieldFPS              = "fps"
	FieldBitrate          = "bitrate"
	FieldKeyframeInterval = "keyframe_interval"
)

// MediaReport is one sustained observation of a capture. Media is zero when no
// complete window was measured.
type MediaReport struct {
	ApplyTicket
	State MediaState
	Media MediaProgress
}

// MediaReporter is an ApplyController that also takes media reports. One that
// does not only leaves them in the Producer's log.
type MediaReporter interface {
	ReportMedia(context.Context, MediaReport) error
}

// CompareMedia names the declared capture constraints that the observed media
// does not meet, none when it conforms. ErrInvalid is evidence too incomplete
// to compare: a zero or unknown measurement is never a difference.
//
// A bitrate is a ceiling, not a target. A bounded burst allowance accounts for
// startup IDRs.
func CompareMedia(want Profile, got MediaProgress) ([]string, error) {
	if got.Frames < 2 || got.Frames > 120000 || got.Keyframes < 1 || got.Keyframes > got.Frames || got.FirstMediaAt.IsZero() || got.LastMediaAt.Sub(got.FirstMediaAt) < 500*time.Millisecond || got.LastMediaAt.Sub(got.FirstMediaAt) > time.Minute {
		return nil, ErrInvalid
	}
	if got.Codec == "" || got.Width <= 0 || got.Height <= 0 || math.IsNaN(got.FPS) || math.IsInf(got.FPS, 0) || got.FPS <= 0 || got.Bitrate <= 0 {
		return nil, ErrInvalid
	}
	var out []string
	if want.Codec != "" && want.Codec != got.Codec {
		out = append(out, FieldCodec)
	}
	if want.Width > 0 && want.Width != got.Width || want.Height > 0 && want.Height != got.Height {
		out = append(out, FieldResolution)
	}
	if want.FPS > 0 && math.Abs(got.FPS-want.FPS) > math.Max(0.5, want.FPS*0.05) {
		out = append(out, FieldFPS)
	}
	if want.MaxBitrate > 0 && float64(got.Bitrate) > float64(want.MaxBitrate)*1.25 {
		out = append(out, FieldBitrate)
	}
	if want.KeyframeInterval > 0 && (got.KeyframeInterval <= 0 || got.KeyframeInterval > want.KeyframeInterval+want.KeyframeInterval/4+50*time.Millisecond) {
		out = append(out, FieldKeyframeInterval)
	}
	return out, nil
}

// CheckMedia says whether the observed media is a capture of the declared
// profile. It requires observed facts for every declared constraint, and refuses
// each difference CompareMedia names but one: a cadence below the declared one.
// A camera lengthens its exposure in the dark and is still the camera that was
// published, so its capture is applied, and that it delivers less is its media
// health's to say. Its keyframes are as many frames apart as in the light, so
// their interval is held to the declared one at the declared cadence.
func CheckMedia(want Profile, got MediaProgress) error {
	fields, err := CompareMedia(want, got)
	if err != nil {
		return err
	}
	if slices.Contains(fields, FieldFPS) && got.FPS < want.FPS {
		got.KeyframeInterval = time.Duration(float64(got.KeyframeInterval) * got.FPS / want.FPS)
		want.FPS = 0
		if fields, err = CompareMedia(want, got); err != nil {
			return err
		}
	}
	if len(fields) != 0 {
		return ErrConflict
	}
	return nil
}
