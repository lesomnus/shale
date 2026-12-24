package core

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/cameraprogress"
	"github.com/lesomnus/shale/provision"
	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// reconcileFixture is a mediaFixture whose camera was enrolled by a job, under
// a policy that is the network's active one.
type reconcileFixture struct {
	*mediaFixture
	policy   *api.CameraPolicy
	enrolled *api.CameraJob
	run      provision.Run
}

func newReconcileFixture(t *testing.T, permit *api.CameraReconcilePolicy) *reconcileFixture {
	t.Helper()
	x := &reconcileFixture{mediaFixture: newMediaFixture(t)}
	ctx, tenant := t.Context(), api.TenantRef_builder{Id: x.tenant.GetId()}.Build()
	x.run = newProgressFixture(t, false).run
	x.run.Plan.ProfileToken = "main"
	x.run.Effective.Video = camera.DesiredState{Codec: "h264", Width: 1920, Height: 1080, FPS: 25, Bitrate: 2_000_000, GOP: 50}
	x.run.Effective.Initialization.TimeSync = camera.TimeSync{}
	preset, err := x.sink.CameraPreset().Add(ctx, api.CameraPresetAddRequest_builder{Tenant: tenant, Alias: "yard-main", PresetKey: "yard-main", Revision: "1"}.Build())
	require.NoError(t, err)
	x.policy, err = x.sink.CameraPolicy().Add(ctx, api.CameraPolicyAddRequest_builder{Tenant: tenant, Alias: "yard", PolicyKey: "yard", Revision: "1", Network: api.CameraNetworkRef_builder{Id: x.network.GetId()}.Build(), Preset: api.CameraPresetRef_builder{Id: preset.GetId()}.Build(), Enrollment: api.CameraEnrollmentPolicy_builder{Reconcile: permit}.Build()}.Build())
	require.NoError(t, err)
	x.activate(x.policy)
	inputs := cameraEnrollmentInputs(x.policy, preset, false, x.device)
	ref := func(purpose string) *api.CameraCredentialReference {
		return api.CameraCredentialReference_builder{Provider: "fixture", Id: purpose, Version: "1", Purpose: purpose}.Build()
	}
	inputs.SetManagementCredential(ref("management"))
	inputs.SetStreamingCredential(ref("streaming"))
	x.enrolled, err = x.sink.CameraJob().Add(ctx, api.CameraJobAddRequest_builder{Tenant: tenant, Binding: api.CameraBindingRef_builder{Id: x.bound.GetId()}.Build(), Assignment: api.CameraAssignmentRef_builder{Id: x.assignment.GetId()}.Build(), RequestKey: "enroll", RequestHash: []byte{1}, Stage: api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE, AssignmentGeneration: 1, PublishedRevision: 7, Inputs: inputs, Observed: progressObservation(t, x.run)}.Build())
	require.NoError(t, err)
	desired := proto.Clone(x.bound.GetDesired()).(*api.CameraCaptureSpec)
	desired.SetCredential(inputs.GetStreamingCredential())
	x.patch(api.CameraBindingPatchRequest_builder{Desired: desired})
	return x
}

func (x *reconcileFixture) activate(p *api.CameraPolicy) {
	x.t.Helper()
	v := api.CameraNetworkPatchRequest_builder{Ref: api.CameraNetworkRef_builder{Id: x.network.GetId()}.Build(), DateUpdatedForce: z.Ptr(true)}
	if p == nil {
		v.ActivePolicyIdNull = z.Ptr(true)
	} else {
		v.ActivePolicyId = p.GetId()
	}
	_, err := x.sink.CameraNetwork().Patch(x.t.Context(), v.Build())
	require.NoError(x.t, err)
}

// drift reports a mismatch after d, and answers what was decided.
func (x *reconcileFixture) drift(d time.Duration) *api.CameraReconcileState {
	x.t.Helper()
	x.now = x.now.Add(d)
	return x.report("mismatch", x.measured(fps(19.9))).GetReconcile()
}

func (x *reconcileFixture) jobs() []*api.CameraJob {
	x.t.Helper()
	rows, err := x.sink.CameraJob().List(x.t.Context(), api.CameraJobListRequest_builder{}.Build())
	require.NoError(x.t, err)
	var out []*api.CameraJob
	for _, j := range rows.GetItems() {
		if cameraReconciles(j) {
			out = append(out, j)
		}
	}
	return out
}

func (x *reconcileFixture) job(id []byte) *api.CameraJob {
	x.t.Helper()
	j, err := x.sink.CameraJob().Get(x.t.Context(), api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: id}.Build()}.Build())
	require.NoError(x.t, err)
	return j
}

func (x *reconcileFixture) worked(id []byte, b api.CameraJobPatchRequest_builder) {
	x.t.Helper()
	b.Ref, b.DateUpdatedForce = api.CameraJobRef_builder{Id: id}.Build(), z.Ptr(true)
	_, err := x.sink.CameraJob().Patch(x.t.Context(), b.Build())
	require.NoError(x.t, err)
}

// ended is a job its Worker ended with code, after a write or without one.
func (x *reconcileFixture) ended(id []byte, stage api.CameraJobStage, code string, wrote bool) {
	x.t.Helper()
	run := x.run
	if wrote {
		run.Events = []provision.Event{{At: run.UpdatedAt, Stage: provision.Applying, Code: "apply_started"}}
	}
	o := progressObservation(x.t, run)
	o.SetCode(code)
	x.worked(id, api.CameraJobPatchRequest_builder{Stage: z.Ptr(stage), Observed: o})
}

func (x *reconcileFixture) asWorker() func(id []byte) (*api.CameraJob, error) {
	return func(id []byte) (*api.CameraJob, error) {
		j := x.job(id)
		return x.core.CameraJob().Claim(x.as(x.worker.GetId(), x.worker), api.CameraJobClaimRequest_builder{Ref: api.CameraJobRef_builder{Id: id}.Build(), LeaseSeconds: 60, OperationKey: "claim-" + mustId(id).String(), ExpectedVersion: j.GetDateUpdated()}.Build())
	}
}

func (x *reconcileFixture) check(j *api.CameraJob) error {
	_, err := x.core.CameraWorker().CheckJob(x.as(x.worker.GetId(), x.worker), api.CameraWorkerCheckJobRequest_builder{Ref: api.CameraJobRef_builder{Id: j.GetId()}.Build(), LeaseGeneration: j.GetLeaseGeneration(), AssignmentGeneration: j.GetAssignmentGeneration()}.Build())
	return err
}

func TestCameraReconcileNeedsThePolicysLeave(t *testing.T) {
	x := newReconcileFixture(t, nil)
	state := x.drift(0)
	require.Equal(t, "report_only", state.GetCode())
	require.Empty(t, x.jobs())
}

func TestCameraReconcileMakesOneJobOfWhatWasPublished(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	for _, s := range []string{"unacknowledged", "conforming"} {
		x.report(s, x.measured())
	}
	x.report("unproven", nil)
	require.Empty(t, x.jobs(), "only settings that may differ are read back")

	state := x.drift(0)
	require.Equal(t, "scheduled", state.GetCode())
	require.Equal(t, int32(1), state.GetAttempts())
	again := x.drift(5 * time.Minute)
	require.Equal(t, state.GetJobId(), again.GetJobId())
	require.Equal(t, int32(1), again.GetAttempts())
	jobs := x.jobs()
	require.Len(t, jobs, 1, "reports of one drift make one job")
	in := jobs[0].GetInputs()
	require.True(t, proto.Equal(x.enrolled.GetInputs().GetPolicy(), in.GetPolicy()))
	require.True(t, proto.Equal(x.enrolled.GetInputs().GetManagementCredential(), in.GetManagementCredential()))
	require.False(t, in.GetAllowActivation())
	require.True(t, proto.Equal(x.profile(), in.GetReconcile().GetProfile()))
	require.Equal(t, int64(7), in.GetReconcile().GetSpecRevision())
	require.InDelta(t, 25, in.GetReconcile().GetSettings().GetVideo().GetFps(), 0)
	require.Equal(t, "main", in.GetReconcile().GetSettings().GetVideo().GetProfileToken())

	resolved, err := x.core.cameraResolvePreset(t.Context(), jobs[0], x.assignment, x.device, nil)
	require.NoError(t, err)
	require.True(t, cameraPresetReferenceMatches(resolved, jobs[0]))
}

func TestCameraReconcileOfAMatchingCameraBacksOffAndStops(t *testing.T) {
	x := newReconcileFixture(t, api.CameraReconcilePolicy_builder{MaxAttempts: 2, RetrySeconds: 600}.Build())
	state := x.drift(0)
	x.ended(state.GetJobId(), api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, provision.ConfigurationMatches, false)
	first := x.now

	state = x.drift(5 * time.Minute)
	require.Equal(t, provision.ConfigurationMatches, state.GetCode())
	require.InDelta(t, x.run.Plan.Before.FPS, state.GetReadback().GetFps(), 0)
	require.False(t, state.GetRecent()[0].GetWrote())
	require.True(t, state.GetDateNext().AsTime().Equal(first.Add(10*time.Minute)))
	require.Len(t, x.jobs(), 1)

	state = x.drift(6 * time.Minute)
	require.Equal(t, "scheduled", state.GetCode())
	require.Equal(t, int32(2), state.GetAttempts())
	x.ended(state.GetJobId(), api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, provision.ConfigurationMatches, false)

	for range 20 {
		state = x.drift(time.Hour)
	}
	require.True(t, state.GetExhausted())
	require.Equal(t, provision.ConfigurationMatches, state.GetCode(), "why it stopped stays")
	require.Nil(t, state.GetDateNext())
	require.Len(t, x.jobs(), 2)

	// The lights go on, and off again: another episode, with attempts of its own.
	x.now = x.now.Add(time.Hour)
	ended := x.report("conforming", x.measured())
	require.Equal(t, provision.ConfigurationMatches, ended.GetEnded().GetReconcile().GetCode())
	require.True(t, ended.GetEnded().GetReconcile().GetExhausted())
	require.Empty(t, ended.GetReconcile().GetCode(), "nothing of it is left where the present is told")
	require.Len(t, ended.GetReconcile().GetRecent(), 2, "but what bounds the next ones")
	require.Empty(t, ended.GetEnded().GetReconcile().GetRecent())
	state = x.drift(5 * time.Minute)
	require.Equal(t, "scheduled", state.GetCode())
	require.Equal(t, int32(1), state.GetAttempts())
	require.False(t, state.GetExhausted())
}

func TestCameraReconcileWritesAreBoundedAcrossEpisodes(t *testing.T) {
	x := newReconcileFixture(t, api.CameraReconcilePolicy_builder{MaxAttempts: 2, RetrySeconds: 60}.Build())
	for range 2 {
		state := x.drift(10 * time.Minute)
		require.Equal(t, "scheduled", state.GetCode())
		x.ended(state.GetJobId(), api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE, "", true)
		require.Equal(t, "repaired", x.drift(time.Second).GetRecent()[len(x.jobs())-1].GetCode())
		x.now = x.now.Add(time.Minute)
		x.report("conforming", x.measured())
	}
	state := x.drift(10 * time.Minute)
	require.Equal(t, "rate_limited", state.GetCode(), "somebody sets this camera otherwise again and again")
	require.Len(t, x.jobs(), 2)
	require.True(t, state.GetDateNext().AsTime().After(x.now.Add(20*time.Hour)))
	require.Equal(t, "scheduled", x.drift(24*time.Hour).GetCode())
}

// A wait left over from the last episode is not the day's bounds.
func TestCameraReconcileWaitIsNotTheDaysBounds(t *testing.T) {
	x := newReconcileFixture(t, api.CameraReconcilePolicy_builder{RetrySeconds: 3600}.Build())
	x.ended(x.drift(0).GetJobId(), api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, provision.ConfigurationMatches, false)
	tried := x.now
	x.now = x.now.Add(time.Minute)
	x.report("conforming", x.measured())
	state := x.drift(5 * time.Minute)
	require.Equal(t, "waiting", state.GetCode())
	require.True(t, state.GetDateNext().AsTime().Equal(tried.Add(time.Hour)))
	x.activate(nil)
	require.Equal(t, "report_only", x.drift(time.Minute).GetCode())
	x.activate(x.policy)
	require.Equal(t, "waiting", x.drift(time.Minute).GetCode(), "it is allowed again")
	require.Equal(t, "scheduled", x.drift(time.Hour).GetCode())
}

// A repair that wrote and was executed again planned over its own write.
func TestCameraReconcileTellsWhatTheRepairFound(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	id := x.drift(0).GetJobId()
	was := x.run.Plan.Before
	was.FPS, was.StreamURI, was.Evidence = 20, "", nil
	x.run.Found = &was
	x.ended(id, api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE, "", true)
	settled := cameraReconcileOutcome(x.binding().GetMedia(), x.job(id))
	require.InDelta(t, 20, settled.GetReconcile().GetReadback().GetFps(), 0)

	// Its capture may conform before the job is done.
	x.now = x.now.Add(time.Minute)
	x.report("conforming", x.measured())
	settled = cameraReconcileOutcome(x.binding().GetMedia(), x.job(id))
	require.Equal(t, "repaired", settled.GetEnded().GetReconcile().GetCode())
	require.InDelta(t, 20, settled.GetEnded().GetReconcile().GetReadback().GetFps(), 0)
	require.Equal(t, "repaired", settled.GetReconcile().GetRecent()[0].GetCode())
	require.Empty(t, settled.GetReconcile().GetCode())
}

func TestCameraReconcileEpisodeGoesOnThroughItsOwnPublication(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	state := x.drift(0)
	began := x.binding().GetMedia().GetDateBegan()
	x.worked(state.GetJobId(), api.CameraJobPatchRequest_builder{PublishedRevision: z.Ptr(int64(8))})
	x.ended(state.GetJobId(), api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE, "", true)
	settled := cameraReconcileOutcome(x.binding().GetMedia(), x.job(state.GetJobId()))
	require.Equal(t, "repaired", settled.GetReconcile().GetCode())
	x.patch(api.CameraBindingPatchRequest_builder{Media: settled})
	x.publish(8, strings.Repeat("b", 32), 2)
	state = x.drift(0)
	require.True(t, proto.Equal(began, x.binding().GetMedia().GetDateBegan()), "the repair did not hold: the same episode")
	require.Equal(t, int32(1), state.GetAttempts())
}

func TestCameraReconcileGivesWayToAnOperator(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	claim := x.asWorker()
	state := x.drift(0)
	repair, err := claim(state.GetJobId())
	require.NoError(t, err)
	require.NoError(t, x.check(repair))

	create := func(key string, edit func(*api.CameraJobInputs)) (*api.CameraJob, error) {
		in := proto.Clone(x.enrolled.GetInputs()).(*api.CameraJobInputs)
		if edit != nil {
			edit(in)
		}
		return x.core.CameraJob().Create(x.asOperator(), api.CameraJobCreateRequest_builder{Binding: api.CameraBindingRef_builder{Id: x.bound.GetId()}.Build(), RequestKey: key, Inputs: in}.Build())
	}
	_, err = create("reconcile/mine", nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "the key is the control plane's")
	_, err = create("mine", func(in *api.CameraJobInputs) { in.SetReconcile(repair.GetInputs().GetReconcile()) })
	require.Equal(t, codes.InvalidArgument, status.Code(err), "nobody asks for a reconciliation by hand")
	require.NoError(t, x.check(repair), "a refused request takes nothing over")

	theirs, err := create("mine", nil)
	require.NoError(t, err)
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, x.job(repair.GetId()).GetStage())
	require.Equal(t, "superseded", x.binding().GetMedia().GetReconcile().GetCode())
	require.Error(t, x.check(repair), "its Worker starts no further write")
	_, err = claim(theirs.GetId())
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "one it sent may still be under way")
	require.Equal(t, "job_active", x.drift(time.Minute+time.Second).GetCode())
	_, err = claim(theirs.GetId())
	require.NoError(t, err)
	require.Len(t, x.jobs(), 1)
}

// failedOnce is j reported by its Worker as failed with code and still
// unfinished, asking for after.
func (x *reconcileFixture) failedOnce(j *api.CameraJob, stage api.CameraJobStage, code string, after time.Duration) *api.CameraJob {
	x.t.Helper()
	out, err := x.core.CameraJob().Report(x.as(x.worker.GetId(), x.worker), api.CameraJobReportRequest_builder{Ref: api.CameraJobRef_builder{Id: j.GetId()}.Build(), ExpectedVersion: j.GetDateUpdated(), OperationKey: "failed-" + strconv.FormatInt(x.now.UnixNano(), 10), LeaseGeneration: j.GetLeaseGeneration(), AssignmentGeneration: j.GetAssignmentGeneration(), Stage: stage, Observed: api.CameraJobObservation_builder{Code: code}.Build(), RetryAfterMs: z.Ptr(after.Milliseconds())}.Build())
	require.NoError(x.t, err)
	return out
}

func (x *reconcileFixture) offered() []*api.CameraWorkerWork {
	x.t.Helper()
	out, err := x.core.CameraWorker().Poll(x.as(x.worker.GetId(), x.worker), api.CameraWorkerPollRequest_builder{Reconcile: true}.Build())
	require.NoError(x.t, err)
	return out.GetJobs()
}

func TestCameraReconcileIsBoundedByItsOwnTimeAndNotParked(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	x.now = time.Now().Truncate(time.Second) // the store dates a row by its own clock
	id := x.drift(0).GetJobId()
	key := 0
	for n := int32(1); n <= cameraJobMaxFailures+2; n++ {
		require.Len(t, x.offered(), 1)
		key++
		j := x.job(id)
		j, err := x.core.CameraJob().Claim(x.as(x.worker.GetId(), x.worker), api.CameraJobClaimRequest_builder{Ref: api.CameraJobRef_builder{Id: id}.Build(), LeaseSeconds: 60, OperationKey: "claim-" + strings.Repeat("x", key), ExpectedVersion: j.GetDateUpdated()}.Build())
		require.NoError(t, err)
		j = x.failedOnce(j, api.CameraJobStage_CAMERA_JOB_STAGE_WAITING, "interrupted", time.Hour)
		require.Equal(t, n, j.GetRetry().GetFailures())
		require.False(t, j.GetRetry().GetParked())
		require.True(t, j.GetRetry().GetDateNext().AsTime().Equal(x.now.Add(time.Minute)), "an hour is longer than it has")
		require.Empty(t, x.offered())
		require.Equal(t, int32(1), x.binding().GetMedia().GetReconcile().GetAttempts(), "one attempt, however often it is executed")
		x.now = x.now.Add(time.Minute)
	}

	// Its time ends it while it waits for another execution, too.
	x.worked(id, api.CameraJobPatchRequest_builder{Retry: api.CameraJobRetry_builder{Failures: 1, Code: "interrupted", DateNext: timestamppb.New(x.now.Add(time.Hour))}.Build()})
	x.now = x.now.Add(cameraReconcileLimit)
	require.Empty(t, x.offered())
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_FAILED, x.job(id).GetStage())
	require.Equal(t, "timeout", x.binding().GetMedia().GetReconcile().GetCode())
	_, err := x.core.CameraJob().Resume(x.asOperator(), api.CameraJobResumeRequest_builder{Ref: api.CameraJobRef_builder{Id: id}.Build()}.Build())
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "a finished repair is not resumed")
}

func TestCameraReconcileCanceledByAnOperator(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	repair, err := x.asWorker()(x.drift(0).GetJobId())
	require.NoError(t, err)
	before := x.binding()
	cancel := api.CameraJobCancelRequest_builder{Ref: api.CameraJobRef_builder{Id: repair.GetId()}.Build()}.Build()
	canceled, err := x.core.CameraJob().Cancel(x.asOperator(), cancel)
	require.NoError(t, err)
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, canceled.GetStage())
	require.Equal(t, "canceled", canceled.GetObserved().GetCode())
	again, err := x.core.CameraJob().Cancel(x.asOperator(), cancel)
	require.NoError(t, err)
	require.True(t, proto.Equal(canceled, again), "canceling again changes nothing")
	require.Error(t, x.check(repair), "its Worker starts no further write")
	require.True(t, proto.Equal(before.GetDesired(), x.binding().GetDesired()))
	require.True(t, x.binding().GetCollect())

	state := x.binding().GetMedia().GetReconcile()
	require.Equal(t, "canceled", state.GetCode())
	require.Equal(t, "canceled", state.GetRecent()[0].GetCode())
	require.True(t, state.GetExhausted())

	// The next job waits out the write that may still be under way.
	theirs, err := x.core.CameraJob().Create(x.asOperator(), api.CameraJobCreateRequest_builder{Binding: api.CameraBindingRef_builder{Id: x.bound.GetId()}.Build(), RequestKey: "mine", Inputs: x.enrolled.GetInputs()}.Build())
	require.NoError(t, err)
	_, err = x.asWorker()(theirs.GetId())
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	x.now = x.now.Add(time.Minute + time.Second)
	_, err = x.asWorker()(theirs.GetId())
	require.NoError(t, err)
	x.ended(theirs.GetId(), api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, "", false)

	// The canceled repair is not made again in its episode, and is in the next.
	for range 5 {
		require.Equal(t, "canceled", x.drift(5*time.Hour).GetCode())
	}
	require.Len(t, x.jobs(), 1)
	x.now = x.now.Add(time.Minute)
	x.report("conforming", x.measured())
	require.Equal(t, "scheduled", x.drift(5*time.Minute).GetCode())
}

func TestCameraReconcileResumedByAnOperator(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	repair, err := x.asWorker()(x.drift(0).GetJobId())
	require.NoError(t, err)
	x.failedOnce(repair, api.CameraJobStage_CAMERA_JOB_STAGE_WAITING, "interrupted", time.Minute)
	require.Empty(t, x.offered())
	resume := api.CameraJobResumeRequest_builder{Ref: api.CameraJobRef_builder{Id: repair.GetId()}.Build()}.Build()
	j, err := x.core.CameraJob().Resume(x.asOperator(), resume)
	require.NoError(t, err)
	require.Nil(t, j.GetRetry())
	require.Len(t, x.offered(), 1)

	x.activate(nil)
	_, err = x.core.CameraJob().Resume(x.asOperator(), resume)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "what fences it is not lifted")
}

func TestCameraReconcileFences(t *testing.T) {
	for name, tc := range map[string]struct {
		code string
		edit func(*reconcileFixture)
	}{
		"policy withdrawn": {"policy_withdrawn", func(x *reconcileFixture) { x.activate(nil) }},
		"collection stopped": {"superseded", func(x *reconcileFixture) {
			x.patch(api.CameraBindingPatchRequest_builder{Collect: z.Ptr(false)})
		}},
		"another specification": {"superseded", func(x *reconcileFixture) { x.publish(8, strings.Repeat("b", 32), 2) }},
		// The store dates a row by its own clock, not the fixture's.
		"taking too long": {"timeout", func(x *reconcileFixture) { x.now = time.Now().Add(31 * time.Minute) }},
	} {
		t.Run(name, func(t *testing.T) {
			x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
			state := x.drift(0)
			j, err := x.asWorker()(state.GetJobId())
			require.NoError(t, err)
			require.NoError(t, x.check(j))
			tc.edit(x)
			require.Error(t, x.check(j), "asked before every device operation")
			if name == "taking too long" {
				// A lease is shorter than the job's time, so it is claimed anew.
				_, err = x.asWorker()(state.GetJobId())
				require.Error(t, err)
			}
			out, err := x.core.CameraWorker().Poll(x.as(x.worker.GetId(), x.worker), api.CameraWorkerPollRequest_builder{Reconcile: true}.Build())
			require.NoError(t, err)
			require.Empty(t, out.GetJobs())
			require.Equal(t, tc.code, x.job(j.GetId()).GetObserved().GetCode())
			require.Equal(t, tc.code, x.binding().GetMedia().GetReconcile().GetCode())
		})
	}
}

func TestCameraReconcileIsShownToWorkersThatRunIt(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	x.drift(0)
	for _, able := range []bool{false, true} {
		out, err := x.core.CameraWorker().Poll(x.as(x.worker.GetId(), x.worker), api.CameraWorkerPollRequest_builder{Reconcile: able}.Build())
		require.NoError(t, err)
		require.Len(t, out.GetJobs(), map[bool]int{false: 0, true: 1}[able])
	}
}

func TestCameraReconcileWithoutAWorkerOrAPinnedConfiguration(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	x.worked(x.enrolled.GetId(), api.CameraJobPatchRequest_builder{Observed: &api.CameraJobObservation{}})
	require.Equal(t, "configuration_unpinned", x.drift(0).GetCode())
	_, err := x.sink.CameraAssignment().Patch(t.Context(), api.CameraAssignmentPatchRequest_builder{Ref: api.CameraAssignmentRef_builder{Id: x.assignment.GetId()}.Build(), WorkerIdNull: z.Ptr(true), DateUpdatedForce: z.Ptr(true)}.Build())
	require.NoError(t, err)
	require.Equal(t, "worker_unassigned", x.drift(0).GetCode())
	require.Empty(t, x.jobs())
}

func TestCameraReconcilePublishesOnlyARepair(t *testing.T) {
	x := newReconcileFixture(t, &api.CameraReconcilePolicy{})
	j := x.job(x.drift(0).GetJobId())
	spec := func(edit ...func(*api.CameraCaptureProfile)) *api.CameraCaptureSpec {
		p := x.profile()
		p.SetKeyframeIntervalMs(2040)
		for _, f := range edit {
			f(p)
		}
		return api.CameraCaptureSpec_builder{Profile: p}.Build()
	}
	run := x.run
	require.Error(t, cameraReconcilePublish(j, progressObservation(t, run), spec()), "it wrote nothing")
	run.Events = []provision.Event{{At: run.UpdatedAt, Stage: provision.Applying, Code: "apply_started"}}
	wrote := progressObservation(t, run)
	require.NoError(t, cameraReconcilePublish(j, wrote, spec()))
	require.Error(t, cameraReconcilePublish(j, wrote, spec(fps(30))))
	require.NoError(t, cameraReconcilePublish(x.enrolled, wrote, spec(fps(30))), "an enrollment is not held to it")

	decoded, err := cameraprogress.Decode(wrote.GetProgress())
	require.NoError(t, err)
	decoded.Stage = provision.Applying
	require.Error(t, cameraReconcileProgress(j, decoded), "the plan sets 720p30, and 1080p25 was published")
	decoded.Plan.After = camera.MediaProfile{Codec: "h264", Width: 1920, Height: 1080, FPS: 25, Bitrate: 2_000_000, GOP: 50}
	require.NoError(t, cameraReconcileProgress(j, decoded))
}

func TestCameraReconcilePolicyBounds(t *testing.T) {
	require.NoError(t, cameraReconcilePolicy(nil))
	for _, tc := range []struct {
		attempts, retry int32
		ok              bool
	}{{0, 0, true}, {1, 60, true}, {10, 86400, true}, {-1, 0, false}, {11, 0, false}, {0, 59, false}, {0, 86401, false}} {
		err := cameraReconcilePolicy(api.CameraReconcilePolicy_builder{MaxAttempts: tc.attempts, RetrySeconds: tc.retry}.Build())
		require.Equal(t, tc.ok, err == nil, tc)
	}
	now := time.Now()
	state := api.CameraReconcileState_builder{Attempts: 3, Recent: []*api.CameraReconcileAttempt{api.CameraReconcileAttempt_builder{DateAttempted: timestamppb.New(now)}.Build()}}.Build()
	next, limited := cameraReconcileNext(state, 4, 15*time.Minute, now)
	require.Equal(t, 4*time.Hour, next.Sub(now).Round(time.Second))
	require.False(t, limited)
}
