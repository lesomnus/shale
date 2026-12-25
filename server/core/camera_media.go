package core

import (
	"context"
	"slices"

	"github.com/lesomnus/shale/api"
	catalog "github.com/lesomnus/shale/source"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReportMedia records what the current capture's media has been for a while
// against its published profile (docs/producer-lifecycle.md, "Media health").
// It is fenced as Applied is, compares the measurement itself, and changes
// neither the application nor the specification. Repeated reports of one state
// are one episode.
func (s coreCameraAssignment) ReportMedia(ctx context.Context, r *api.CameraReportMediaRequest) (*api.CameraMediaHealth, error) {
	if err := cameraMessage(r); err != nil {
		return nil, err
	}
	if err := cameraTicket(r.GetSequence(), r.GetCaptureEpoch()); err != nil {
		return nil, err
	}
	state := catalog.MediaState(r.GetState())
	switch state {
	case catalog.MediaMismatch, catalog.MediaUnacknowledged, catalog.MediaConforming:
		if err := cameraRuntimeMedia(r.GetMeasured()); err != nil {
			return nil, err
		}
	case catalog.MediaUnproven:
		if r.GetMeasured() != nil {
			return nil, invalid("measured", "unproven media has no complete measurement")
		}
	default:
		return nil, invalid("state", "unknown media state")
	}
	var out *api.CameraMediaHealth
	err := s.producerApplicationTx(ctx, r.GetTarget(), func(ctx context.Context, nx api.Server, a *api.CameraAssignment, b *api.CameraBinding) error {
		starting := b.GetStartingApplication()
		if err := cameraCurrentTicket(starting, a, r.GetTarget(), r.GetSequence(), r.GetCaptureEpoch()); err != nil {
			return err
		}
		now := s.d.now()
		var fields []string
		if state != catalog.MediaUnproven {
			progress := cameraRuntimeProgress(r.GetMeasured())
			if err := cameraFreshProgress(progress, starting, now); err != nil {
				return err
			}
			var err error
			if fields, err = catalog.CompareMedia(cameraCatalogProfile(b.GetDesired().GetProfile()), progress); err != nil {
				return invalid("measured", "a complete measurement is required")
			}
			if (len(fields) != 0) != (state == catalog.MediaMismatch) {
				return invalid("state", "the measurement does not say what its report does")
			}
		}
		next := cameraMediaEpisode(b, api.CameraMediaHealth_builder{
			State: string(state), Fields: fields, Expected: b.GetDesired().GetProfile(), Measured: r.GetMeasured(),
			SpecRevision: r.GetTarget().GetSpecRevision(), CaptureEpoch: r.GetCaptureEpoch(), DateObserved: timestamppb.New(now),
		}.Build())
		if next == nil {
			out = &api.CameraMediaHealth{}
			return nil
		}
		if state == catalog.MediaMismatch {
			if err := New(nx, s.d).cameraReconcile(ctx, a, b, next); err != nil {
				return err
			}
		}
		if proto.Equal(next, b.GetMedia()) {
			out = next
			return nil
		}
		v, err := nx.CameraBinding().Patch(ctx, api.CameraBindingPatchRequest_builder{Ref: api.CameraBindingRef_builder{Id: b.GetId()}.Build(), Media: next, DateUpdated: b.GetDateUpdated()}.Build())
		if err != nil {
			return err
		}
		out = v.GetMedia()
		return nil
	})
	if err != nil {
		return nil, cameraConflict(err)
	}
	return out, nil
}

// cameraMediaEpisode is the binding's media health after a report: the running
// episode carried on, a new one, or the media as it conforms now with the one
// that ended beside it. It is nil when nothing was wrong and nothing is.
func cameraMediaEpisode(b *api.CameraBinding, seen *api.CameraMediaHealth) *api.CameraMediaHealth {
	prior := b.GetMedia()
	if seen.GetState() == string(catalog.MediaConforming) {
		if prior == nil {
			return nil
		}
		// One that ended before `ended` was kept says conforming beside the
		// numbers of its trouble, which are dropped here.
		mixed := prior.GetDateEnded() != nil
		if prior.GetState() == seen.GetState() && !mixed {
			return prior
		}
		seen.SetDateBegan(seen.GetDateObserved())
		if old := prior.GetReconcile(); old != nil {
			// What bounds the attempts of later episodes goes on; what was
			// decided in this one is its own.
			seen.SetReconcile(api.CameraReconcileState_builder{Recent: old.GetRecent()}.Build())
		}
		if !mixed {
			ended := proto.Clone(prior).(*api.CameraMediaHealth)
			ended.SetDateEnded(seen.GetDateObserved())
			if state := ended.GetReconcile(); state != nil {
				state.SetRecent(nil)
				state.ClearDateNext()
			}
			seen.SetEnded(ended)
		}
		return seen
	}
	seen.SetDateBegan(seen.GetDateObserved())
	if cameraSameEpisode(prior, seen) {
		seen.SetDateBegan(prior.GetDateBegan())
	}
	cameraReconcileCarry(prior, seen, seen.GetDateObserved().AsTime())
	return seen
}

// cameraSameEpisode says a report goes on with the prior one's: the same state
// of the same specification, differing in the same way. A specification a repair
// of this episode published again is the same one.
func cameraSameEpisode(prior, seen *api.CameraMediaHealth) bool {
	same := prior.GetSpecRevision() == seen.GetSpecRevision() || slices.ContainsFunc(prior.GetReconcile().GetRecent(), func(v *api.CameraReconcileAttempt) bool {
		return v.GetPublishedRevision() == seen.GetSpecRevision()
	})
	return same && prior.GetState() == seen.GetState() && slices.Equal(cameraDifference(prior), cameraDifference(seen))
}

// cameraDifference is what tells one episode's trouble from another's. A
// cadence below its profile is what a dark scene does and one above it what a
// changed setting does, so the one does not go on as the other. A cadence takes
// the keyframe interval and the bitrate with it, over or just under their
// tolerance: beside another field they tell nothing.
func cameraDifference(v *api.CameraMediaHealth) []string {
	var out, follow []string
	for _, f := range v.GetFields() {
		switch f {
		case catalog.FieldFPS:
			if v.GetMeasured().GetProfile().GetFps() < v.GetExpected().GetFps() {
				f += " below"
			}
			out = append(out, f)
		case catalog.FieldBitrate, catalog.FieldKeyframeInterval:
			follow = append(follow, f)
		default:
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return follow
	}
	return out
}
