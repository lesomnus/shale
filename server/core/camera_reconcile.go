package core

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	presetwire "github.com/lesomnus/shale/internal/camerapreset"
	"github.com/lesomnus/shale/internal/cameraprogress"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/camerajob"
	"github.com/lesomnus/shale/internal/ent/predicate"
	"github.com/lesomnus/shale/provision"
	"github.com/lesomnus/z"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Reconciling a drifted camera (docs/camera-policy.md, "Reconciling drift").
//
// The CP decides, at a Producer's report and nowhere else, whether to make a
// job; the Worker reads the camera before it writes. So a camera whose media a
// dark scene slowed is read a few times and never written, and one whose
// settings were changed is written once.

const (
	// cameraReconcileKey begins the request key of every job made here. It is
	// refused from callers, so it also tells these jobs from an operator's in
	// a query.
	cameraReconcileKey = "reconcile/"
	// cameraReconcileLimit is how long one may stay unsettled.
	cameraReconcileLimit = 30 * time.Minute
	// cameraReconcileDay is what the bounds across episodes are of.
	cameraReconcileDay = 24 * time.Hour
	// cameraReconcileMaxDelay is the longest one waits between two executions.
	cameraReconcileMaxDelay = time.Minute

	cameraReconcileAttempts = 4
	cameraReconcileRetry    = 15 * time.Minute
)

// The codes of CameraReconcileState that are not a job's own.
const (
	reconcileReportOnly  = "report_only"
	reconcileScheduled   = "scheduled"
	reconcileRepaired    = "repaired"
	reconcileJobActive   = "job_active"
	reconcileUnassigned  = "worker_unassigned"
	reconcileUnpinned    = "configuration_unpinned"
	reconcileUnavailable = "unavailable"
	reconcileRateLimited = "rate_limited"
	reconcileWaiting     = "waiting"
	reconcileSuperseded  = "superseded"
	reconcileWithdrawn   = "policy_withdrawn"
	reconcileTimeout     = "timeout"
	reconcileCanceled    = "canceled"
)

func cameraReconciles(j *api.CameraJob) bool { return j.GetInputs().GetReconcile() != nil }

// cameraEnrollments keeps a query to the jobs somebody asked for: what the
// latest of them says is what a camera was enrolled with.
func cameraEnrollments() predicate.CameraJob {
	return camerajob.Not(camerajob.RequestKeyHasPrefix(cameraReconcileKey))
}

func cameraUnfinished() predicate.CameraJob {
	return camerajob.StageNotIn(int32(api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE), int32(api.CameraJobStage_CAMERA_JOB_STAGE_FAILED), int32(api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED))
}

// cameraRequestKey refuses a caller the keys this CP makes for itself.
func cameraRequestKey(key string) error {
	if strings.HasPrefix(key, cameraReconcileKey) {
		return invalid("request_key", "keys beginning with reconcile/ are the control plane's own")
	}
	return cameraToken("request_key", key)
}

func cameraReconcilePolicy(p *api.CameraReconcilePolicy) error {
	if p == nil {
		return nil
	}
	if n := p.GetMaxAttempts(); n < 0 || n > 10 {
		return invalid("reconcile.max_attempts", "1 to 10 attempts, or 0 for the default")
	}
	if n := p.GetRetrySeconds(); n != 0 && (n < 60 || n > 86400) {
		return invalid("reconcile.retry_seconds", "60 to 86400 seconds, or 0 for the default")
	}
	return nil
}

func cameraReconcileInputs(v *api.CameraReconcileInputs) error {
	if v == nil {
		return nil
	}
	if _, err := presetwire.DecodeSettings(v.GetSettings()); err != nil {
		return invalid("reconcile.settings", "invalid pinned device settings")
	}
	if v.GetSpecRevision() < 1 || v.GetAssignmentGeneration() < 1 {
		return invalid("reconcile", "a published specification and assignment are required")
	}
	return cameraProfile(v.GetProfile(), true)
}

// cameraReconcilePermit is the active policy's leave to write a recording
// camera's settings, nil without it.
func (s Core) cameraReconcilePermit(ctx context.Context, network []byte) (*api.CameraReconcilePolicy, error) {
	nx := s.Next()
	n, err := nx.CameraNetwork().Get(ctx, api.CameraNetworkGetRequest_builder{Ref: api.CameraNetworkRef_builder{Id: network}.Build()}.Build())
	if err != nil || len(n.GetActivePolicyId()) == 0 {
		return nil, err
	}
	p, err := nx.CameraPolicy().Get(ctx, api.CameraPolicyGetRequest_builder{Ref: api.CameraPolicyRef_builder{Id: n.GetActivePolicyId()}.Build()}.Build())
	if status.Code(err) == codes.NotFound {
		return nil, nil
	}
	return p.GetEnrollment().GetReconcile(), err
}

// cameraReconcileEnd is why an unsettled reconciliation may not go on, and what
// it then ends as; empty while it may. It is asked before every device
// operation, so an operator's edit, a stop, a reassignment or a policy without
// leave stops the writes of a job that is already running.
func (s Core) cameraReconcileEnd(ctx context.Context, j *api.CameraJob, a *api.CameraAssignment, b *api.CameraBinding) (string, api.CameraJobStage, error) {
	const canceled = api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED
	in := j.GetInputs().GetReconcile()
	if in == nil {
		return "", 0, nil
	}
	want := in.GetSpecRevision()
	if j.GetPublishedRevision() > 0 {
		want = j.GetPublishedRevision()
	}
	if in.GetAssignmentGeneration() != a.GetGeneration() || !b.GetCollect() || b.GetDesired().GetRevision() != want {
		return reconcileSuperseded, canceled, nil
	}
	if s.d.now().Sub(j.GetDateCreated().AsTime()) > cameraReconcileLimit {
		return reconcileTimeout, api.CameraJobStage_CAMERA_JOB_STAGE_FAILED, nil
	}
	if j.GetPublishedRevision() == 0 {
		p, err := s.cameraReconcilePermit(ctx, a.GetNetwork().GetId())
		if err != nil {
			return "", 0, err
		}
		if p == nil {
			return reconcileWithdrawn, canceled, nil
		}
	}
	return "", 0, nil
}

func (s Core) cameraReconcileCurrent(ctx context.Context, j *api.CameraJob, a *api.CameraAssignment, b *api.CameraBinding) error {
	code, _, err := s.cameraReconcileEnd(ctx, j, a, b)
	if err != nil {
		return err
	}
	if code != "" {
		return failed("camera reconciliation is no longer current: %s", code)
	}
	return nil
}

// cameraEndReconcile settles the job alone. Its lease keeps its expiry: a write
// already sent to the camera is not recalled, so Claim holds the next job back
// until then (cameraCutLease).
func (s Core) cameraEndReconcile(ctx context.Context, j *api.CameraJob, code string, stage api.CameraJobStage) (*api.CameraJob, error) {
	observed := &api.CameraJobObservation{}
	if j.GetObserved() != nil {
		observed = proto.Clone(j.GetObserved()).(*api.CameraJobObservation)
	}
	observed.SetCode(code)
	return s.Next().CameraJob().Patch(ctx, api.CameraJobPatchRequest_builder{Ref: api.CameraJobRef_builder{Id: j.GetId()}.Build(), Stage: z.Ptr(stage), Observed: observed, DateUpdated: j.GetDateUpdated()}.Build())
}

// cameraCancelReconcile settles the job for an operator who wants no repair, so
// the episode it is of has had its last attempt.
func (s Core) cameraCancelReconcile(ctx context.Context, j *api.CameraJob, b *api.CameraBinding) error {
	if state := b.GetMedia().GetReconcile(); bytes.Equal(state.GetJobId(), j.GetId()) {
		b = proto.Clone(b).(*api.CameraBinding)
		b.GetMedia().GetReconcile().SetExhausted(true)
		b.GetMedia().GetReconcile().ClearDateNext()
	}
	return s.cameraSettleReconcile(ctx, j, b, reconcileCanceled, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED)
}

// cameraSettleReconcile settles the job and says so on its binding.
func (s Core) cameraSettleReconcile(ctx context.Context, j *api.CameraJob, b *api.CameraBinding, code string, stage api.CameraJobStage) error {
	j, err := s.cameraEndReconcile(ctx, j, code, stage)
	if err != nil {
		return err
	}
	media := cameraReconcileOutcome(b.GetMedia(), j)
	if media == nil {
		return nil
	}
	_, err = s.Next().CameraBinding().Patch(ctx, api.CameraBindingPatchRequest_builder{Ref: api.CameraBindingRef_builder{Id: b.GetId()}.Build(), Media: media, DateUpdated: b.GetDateUpdated()}.Build())
	return err
}

// cameraSupersedeReconcile ends a binding's unsettled reconciliation for
// somebody's own intent: theirs never waits for, or loses to, a repair.
func (s Core) cameraSupersedeReconcile(ctx context.Context, binding []byte) error {
	rows, err := s.ent(ctx).CameraJob.Query().Where(camerajob.BindingIdEQ(mustId(binding).Uuid()), camerajob.DateErasedIsNil(), cameraUnfinished(), camerajob.RequestKeyHasPrefix(cameraReconcileKey)).All(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		j, err := s.Next().CameraJob().Get(ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: row.Id[:]}.Build()}.Build())
		if err != nil {
			return err
		}
		b, err := s.Next().CameraBinding().Get(ctx, api.CameraBindingGetRequest_builder{Ref: api.CameraBindingRef_builder{Id: binding}.Build()}.Build())
		if err != nil {
			return err
		}
		if err := s.cameraSettleReconcile(ctx, j, b, reconcileSuperseded, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED); err != nil {
			return err
		}
	}
	return nil
}

// cameraCutLease refuses the camera to another job while a reconciliation that
// was cut off, rather than ended by its Worker, could still have a write under
// way.
func (s Core) cameraCutLease(active *api.CameraJob) error {
	if !cameraReconciles(active) || !active.GetDateLeaseExpired().AsTime().After(s.d.now()) {
		return nil
	}
	switch active.GetObserved().GetCode() {
	case reconcileSuperseded, reconcileWithdrawn, reconcileTimeout, reconcileCanceled:
		return failed("an ended reconciliation holds the camera until its lease expires")
	}
	return nil
}

func cameraReconcileWrote(j *api.CameraJob) bool {
	run, err := cameraprogress.Decode(j.GetObserved().GetProgress())
	return err == nil && run.Wrote()
}

// cameraReconcileOutcome is the binding's media health with a settled job's
// outcome in it, nil when it is not one the health knows of.
func cameraReconcileOutcome(m *api.CameraMediaHealth, j *api.CameraJob) *api.CameraMediaHealth {
	i := slices.IndexFunc(m.GetReconcile().GetRecent(), func(v *api.CameraReconcileAttempt) bool { return bytes.Equal(v.GetJobId(), j.GetId()) })
	if i < 0 {
		return nil
	}
	out := proto.Clone(m).(*api.CameraMediaHealth)
	state := out.GetReconcile()
	attempt := state.GetRecent()[i]
	if !bytes.Equal(state.GetJobId(), j.GetId()) {
		// The episode it was made in may have ended before it did.
		state = out.GetEnded().GetReconcile()
	}
	code := j.GetObserved().GetCode()
	switch {
	case j.GetStage() == api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE:
		code = reconcileRepaired
	case code == "" || code == reconcileScheduled:
		code = reconcileCanceled
	}
	attempt.SetCode(code)
	attempt.SetWrote(cameraReconcileWrote(j))
	attempt.SetPublishedRevision(j.GetPublishedRevision())
	if bytes.Equal(state.GetJobId(), j.GetId()) {
		state.SetCode(code)
		// What the job first read: a later execution of one that wrote reads
		// what it wrote. A Worker older than `found` tells only the last.
		p := j.GetObserved().GetProgress().GetFound()
		if p == nil {
			p = j.GetObserved().GetProgress().GetPlan().GetBefore()
		}
		if p != nil {
			readback := api.CameraCaptureProfile_builder{Codec: p.GetCodec(), Width: p.GetWidth(), Height: p.GetHeight(), Fps: p.GetFps(), MaxBitrateBps: p.GetBitrate()}.Build()
			if p.GetGop() > 0 && p.GetFps() > 0 {
				readback.SetKeyframeIntervalMs(int64(float64(p.GetGop()) * 1000 / p.GetFps()))
			}
			state.SetReadback(readback)
		}
	}
	return out
}

// cameraReconcileCarry takes what was tried before into a new report's health.
// An episode a repair's own publication went through is the same one: that the
// drift is back under the new revision is what its attempts are counted for.
func cameraReconcileCarry(prior, next *api.CameraMediaHealth, now time.Time) {
	old := prior.GetReconcile()
	if old == nil {
		return
	}
	state := proto.Clone(old).(*api.CameraReconcileState)
	state.SetRecent(slices.DeleteFunc(state.GetRecent(), func(v *api.CameraReconcileAttempt) bool {
		return !v.GetDateAttempted().AsTime().After(now.Add(-cameraReconcileDay))
	}))
	if !next.GetDateBegan().AsTime().Equal(prior.GetDateBegan().AsTime()) {
		state = api.CameraReconcileState_builder{Recent: state.GetRecent()}.Build()
	}
	next.SetReconcile(state)
}

// cameraReconcile decides what comes of a mismatch and writes it into m, which
// its caller stores. It runs in the report's transaction, under the assignment's
// lock, which every job of the binding is made under: two reports make one job.
func (s Core) cameraReconcile(ctx context.Context, a *api.CameraAssignment, b *api.CameraBinding, m *api.CameraMediaHealth) error {
	now := s.d.now()
	if m.GetReconcile() == nil {
		m.SetReconcile(&api.CameraReconcileState{})
	}
	say := func(code string) error { m.GetReconcile().SetCode(code); return nil }

	// What earlier attempts came to, if they ended where nobody said so. One is
	// made at a time, but the episode it was made in may have ended since: one
	// still running then answers for this episode too, as it reads the camera
	// now.
	for _, v := range slices.Clone(m.GetReconcile().GetRecent()) {
		if v.GetCode() != reconcileScheduled {
			continue
		}
		j, err := s.Next().CameraJob().Get(ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: v.GetJobId()}.Build()}.Build())
		if err != nil {
			return err
		}
		if !cameraTerminalStage(j.GetStage()) {
			code, stage, err := s.cameraReconcileEnd(ctx, j, a, b)
			if err != nil {
				return err
			}
			if code == "" {
				m.GetReconcile().SetJobId(j.GetId())
				return say(reconcileScheduled)
			}
			if j, err = s.cameraEndReconcile(ctx, j, code, stage); err != nil {
				return err
			}
		}
		if out := cameraReconcileOutcome(m, j); out != nil {
			m.SetReconcile(out.GetReconcile())
		}
	}
	state := m.GetReconcile()
	state.ClearDateNext()
	permit, err := s.cameraReconcilePermit(ctx, a.GetNetwork().GetId())
	if err != nil {
		return err
	}
	if permit == nil {
		return say(reconcileReportOnly)
	}
	if state.GetExhausted() {
		return nil
	}
	busy, err := s.ent(ctx).CameraJob.Query().Where(camerajob.BindingIdEQ(mustId(b.GetId()).Uuid()), camerajob.DateErasedIsNil(), cameraUnfinished()).Exist(ctx)
	if err != nil {
		return err
	}
	if busy {
		return say(reconcileJobActive)
	}
	if len(a.GetWorkerId()) == 0 {
		return say(reconcileUnassigned)
	}
	limit, retry := permit.GetMaxAttempts(), time.Duration(permit.GetRetrySeconds())*time.Second
	if limit == 0 {
		limit = cameraReconcileAttempts
	}
	if retry == 0 {
		retry = cameraReconcileRetry
	}
	if state.GetAttempts() >= limit {
		// The reason of the last attempt stays.
		state.SetExhausted(true)
		return nil
	}
	next, limited := cameraReconcileNext(state, limit, retry, now)
	if next.After(now) {
		state.SetDateNext(timestamppb.New(next))
		if limited {
			return say(reconcileRateLimited)
		}
		switch state.GetCode() {
		case "", reconcileRateLimited, reconcileReportOnly, reconcileJobActive, reconcileUnassigned, reconcileUnpinned, reconcileUnavailable:
			// Nothing was tried in this episode, or what kept it from being
			// tried is over: only the policy's wait is left. The outcome of an
			// attempt stays said instead, beside when the next is due.
			return say(reconcileWaiting)
		}
		return nil
	}
	inputs, err := s.cameraReconcileJob(ctx, a, b, m)
	if err == nil && inputs == nil {
		return say(reconcileUnpinned)
	}
	var j *api.CameraJob
	if err == nil {
		key := fmt.Sprintf("%s%s/%d", cameraReconcileKey, hex.EncodeToString(cameraHash(inputs)[:12]), now.UnixNano())
		j, err = s.cameraAddJob(ctx, a, api.CameraJobCreateRequest_builder{Binding: api.CameraBindingRef_builder{Id: b.GetId()}.Build(), RequestKey: key, Inputs: inputs}.Build())
	}
	switch status.Code(err) {
	case codes.OK:
	case codes.InvalidArgument, codes.FailedPrecondition, codes.PermissionDenied, codes.NotFound:
		// What the camera was published with is no longer allowed or there, as
		// a key approved since. An operator enrolls it again.
		return say(reconcileUnavailable)
	default:
		return err
	}
	state.SetCode(reconcileScheduled)
	state.SetJobId(j.GetId())
	state.SetAttempts(state.GetAttempts() + 1)
	state.SetRecent(append(state.GetRecent(), api.CameraReconcileAttempt_builder{DateAttempted: timestamppb.New(now), JobId: j.GetId(), Code: reconcileScheduled}.Build()))
	return nil
}

// cameraReconcileNext is when another attempt may be made: the policy's wait
// after the last one, four times as long after each in the episode, and no
// sooner than the day's bounds allow. Those are what holds a camera that keeps
// leaving its settings, or its profile, for a new episode each time.
func cameraReconcileNext(state *api.CameraReconcileState, limit int32, retry time.Duration, now time.Time) (time.Time, bool) {
	recent := state.GetRecent()
	if len(recent) == 0 {
		return now, false
	}
	wait := retry
	for i := int32(1); i < state.GetAttempts() && wait < cameraReconcileDay; i++ {
		wait *= 4
	}
	next := recent[len(recent)-1].GetDateAttempted().AsTime().Add(min(wait, cameraReconcileDay))
	limited := false
	bound := func(vs []*api.CameraReconcileAttempt, limit int) {
		if len(vs) < limit {
			return
		}
		if at := vs[len(vs)-limit].GetDateAttempted().AsTime().Add(cameraReconcileDay); at.After(next) {
			next, limited = at, true
		}
	}
	bound(recent, 4*int(limit))
	bound(slices.DeleteFunc(slices.Clone(recent), func(v *api.CameraReconcileAttempt) bool { return !v.GetWrote() }), int(limit))
	return next, limited
}

// cameraReconcileJob is the inputs of a job that puts back what the published
// specification was made with: the job that published it, its policy, preset
// and credential versions, and the settings it ended with. A fallback it took
// stays taken. It never activates, upgrades firmware or sets a clock. Nil when
// the specification was published without a typed configuration.
func (s Core) cameraReconcileJob(ctx context.Context, a *api.CameraAssignment, b *api.CameraBinding, m *api.CameraMediaHealth) (*api.CameraJobInputs, error) {
	nx := s.Next()
	row, err := s.ent(ctx).CameraJob.Query().Where(camerajob.BindingIdEQ(mustId(b.GetId()).Uuid()), camerajob.PublishedRevisionEQ(b.GetDesired().GetRevision()), camerajob.DateErasedIsNil()).Order(ent.Desc(camerajob.FieldId)).First(ctx)
	if ent.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := nx.CameraJob().Get(ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: row.Id[:]}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	run, err := cameraprogress.Decode(j.GetObserved().GetProgress())
	last := j.GetInputs()
	if err != nil || run.Effective == nil || run.Plan == nil || last.GetManagementCredential() == nil || !proto.Equal(last.GetStreamingCredential(), b.GetDesired().GetCredential()) {
		return nil, nil
	}
	settings := camera.MergePresetSettings(camera.PresetSettings{}, *run.Effective)
	settings.Initialization = settings.Initialization.Prerequisites()
	// The encoder profile that is being captured, not one another choice of
	// the driver could fall on now that the camera is set otherwise.
	settings.Video.ProfileToken = run.Plan.ProfileToken
	pinned, err := presetwire.EncodeSettings(settings)
	if err != nil {
		return nil, nil
	}
	var out *api.CameraJobInputs
	if ref := last.GetPolicy(); ref != nil {
		id, err := cameraPresetID(ref.GetId(), DomCameraPolicy)
		if err != nil {
			return nil, err
		}
		p, err := nx.CameraPolicy().Get(ctx, api.CameraPolicyGetRequest_builder{Ref: api.CameraPolicyRef_builder{Id: id}.Build()}.Build())
		if err != nil {
			return nil, err
		}
		preset, err := nx.CameraPreset().Get(ctx, api.CameraPresetGetRequest_builder{Ref: api.CameraPresetRef_builder{Id: p.GetPreset().GetId()}.Build()}.Build())
		if err != nil {
			return nil, err
		}
		d, err := nx.CameraDevice().Get(ctx, api.CameraDeviceGetRequest_builder{Ref: api.CameraDeviceRef_builder{Id: b.GetDevice().GetId()}.Build()}.Build())
		if err != nil {
			return nil, err
		}
		out = cameraEnrollmentInputs(p, preset, false, d)
		out.SetManagementCredential(last.GetManagementCredential())
		out.SetStreamingCredential(last.GetStreamingCredential())
	} else {
		out = proto.Clone(last).(*api.CameraJobInputs)
		out.SetAllowActivation(false)
		out.ClearInitialCredential()
	}
	out.SetReconcile(api.CameraReconcileInputs_builder{Settings: pinned, Profile: b.GetDesired().GetProfile(), SpecRevision: b.GetDesired().GetRevision(), CaptureEpoch: m.GetCaptureEpoch(), AssignmentGeneration: a.GetGeneration()}.Build())
	return out, nil
}

func cameraReconcilePreset(j *api.CameraJob) (camera.DevicePreset, error) {
	settings, err := presetwire.DecodeSettings(j.GetInputs().GetReconcile().GetSettings())
	return camera.DevicePreset{Ref: camera.PresetRef{ID: "job/" + mustId(j.GetId()).String(), Revision: cameraReconcileRevision}, Requested: settings}, err
}

const cameraReconcileRevision = "reconcile-v1"

// cameraReconcileProgress refuses the checkpoint a Worker saves before a write
// that would leave the camera set otherwise than published.
func cameraReconcileProgress(j *api.CameraJob, run provision.Run) error {
	in := j.GetInputs().GetReconcile()
	if in == nil || run.Plan == nil || run.Stage != provision.Applying {
		return nil
	}
	p := in.GetProfile()
	approved := provision.Reconcile{Approved: camera.MediaProfile{Codec: p.GetCodec(), Width: int(p.GetWidth()), Height: int(p.GetHeight()), FPS: p.GetFps(), Bitrate: p.GetMaxBitrateBps()}, KeyframeInterval: time.Duration(p.GetKeyframeIntervalMs()) * time.Millisecond}
	if !approved.Agrees(run.Plan.After) {
		return invalid("progress.plan", "a reconciliation may set the camera only as published")
	}
	return nil
}

// cameraReconcilePublish holds a reconciliation's publication to a repair: it
// wrote the camera, and declares the profile that was published before. The
// keyframe interval is what was measured now.
func cameraReconcilePublish(j *api.CameraJob, o *api.CameraJobObservation, spec *api.CameraCaptureSpec) error {
	in := j.GetInputs().GetReconcile()
	if in == nil {
		return nil
	}
	run, err := cameraprogress.Decode(o.GetProgress())
	if err != nil || !run.Wrote() {
		return failed("a reconciliation that wrote nothing has nothing to publish")
	}
	was, is := proto.Clone(in.GetProfile()).(*api.CameraCaptureProfile), proto.Clone(spec.GetProfile()).(*api.CameraCaptureProfile)
	was.SetKeyframeIntervalMs(0)
	is.SetKeyframeIntervalMs(0)
	if !proto.Equal(was, is) {
		return failed("a reconciliation publishes the approved profile only")
	}
	return nil
}
