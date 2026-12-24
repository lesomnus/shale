package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/shale/api"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// retryFixture is one job of a camera that records already, assigned to an
// adopted Worker, over a real store.
type retryFixture struct {
	*placeFixture
	worker   context.Context
	job      *api.CameraJobRef
	binding  *api.CameraBindingRef
	assigned *api.CameraAssignmentRef
	ops      int
}

func newRetryFixture(t *testing.T, cf *capFixture) *retryFixture {
	f := newPlaceFixture(t, cf)
	ctx := t.Context()
	worker, network, device, assignment, binding, job := pdid.New(DomCameraWorker), pdid.New(DomCameraNetwork), pdid.New(DomCameraDevice), pdid.New(DomCameraAssignment), pdid.New(DomCameraBinding), pdid.New(DomCameraJob)
	row, err := f.sink.CameraWorker().Add(ctx, api.CameraWorkerAddRequest_builder{Id: worker.Bytes(), Tenant: f.tenant, Alias: "edge", HardwareId: "edge", State: api.HostState_HOST_STATE_ADOPTED,
		CertSerial: "serial", DateCertExpired: timestamppb.New(f.now.Add(30 * 24 * time.Hour))}.Build())
	require.NoError(t, err)
	_, err = f.sink.CameraNetwork().Add(ctx, api.CameraNetworkAddRequest_builder{Id: network.Bytes(), Tenant: f.tenant, Alias: "lan", Cidrs: []string{"10.0.0.0/24"}, Revision: 1}.Build())
	require.NoError(t, err)
	_, err = f.sink.CameraAssignment().Add(ctx, api.CameraAssignmentAddRequest_builder{Id: assignment.Bytes(), Tenant: f.tenant,
		Network: api.CameraNetworkRef_builder{Id: network.Bytes()}.Build(), Set: api.SetRef_builder{Id: f.set.GetId()}.Build(),
		Producer: api.ProducerRef_builder{Id: f.producer.Bytes()}.Build(), WorkerSlot: "slot", WorkerId: worker.Bytes(), Generation: 1, CatalogRevision: 4}.Build())
	require.NoError(t, err)
	_, err = f.sink.CameraDevice().Add(ctx, api.CameraDeviceAddRequest_builder{Id: device.Bytes(), Tenant: f.tenant, Network: api.CameraNetworkRef_builder{Id: network.Bytes()}.Build(), DeviceKey: "door-cam", ObservationRevision: 1}.Build())
	require.NoError(t, err)
	_, err = f.sink.CameraBinding().Add(ctx, api.CameraBindingAddRequest_builder{Id: binding.Bytes(), Tenant: f.tenant,
		Assignment: api.CameraAssignmentRef_builder{Id: assignment.Bytes()}.Build(), Device: api.CameraDeviceRef_builder{Id: device.Bytes()}.Build(),
		Source: api.SourceRef_builder{Id: f.srcs[0].GetId()}.Build(), LogicalKey: "door-cam", SourceAlias: f.srcs[0].GetAlias(), Collect: true, AdmittedSpecRevision: 3,
		Desired: api.CameraCaptureSpec_builder{Revision: 3, Input: "rtsp://10.0.0.5/main"}.Build()}.Build())
	require.NoError(t, err)
	_, err = f.sink.CameraJob().Add(ctx, api.CameraJobAddRequest_builder{Id: job.Bytes(), Tenant: f.tenant,
		Binding: api.CameraBindingRef_builder{Id: binding.Bytes()}.Build(), Assignment: api.CameraAssignmentRef_builder{Id: assignment.Bytes()}.Build(),
		RequestKey: "door-job", RequestHash: []byte{1}, Stage: api.CameraJobStage_CAMERA_JOB_STAGE_PENDING, AssignmentGeneration: 1}.Build())
	require.NoError(t, err)

	return &retryFixture{
		placeFixture: f, worker: frame.Into(context.Background(), frame.New(worker, mustId(f.tenant.GetId()), frame.Whole()).WithRow(row)),
		job: api.CameraJobRef_builder{Id: job.Bytes()}.Build(), binding: api.CameraBindingRef_builder{Id: binding.Bytes()}.Build(), assigned: api.CameraAssignmentRef_builder{Id: assignment.Bytes()}.Build(),
	}
}

func (f *retryFixture) read() *api.CameraJob {
	f.t.Helper()
	v, err := f.sink.CameraJob().Get(f.t.Context(), api.CameraJobGetRequest_builder{Ref: f.job}.Build())
	require.NoError(f.t, err)
	return v
}

func (f *retryFixture) op() string { f.ops++; return fmt.Sprintf("op-%d", f.ops) }

func (f *retryFixture) claim() (*api.CameraJob, error) {
	return f.core.CameraJob().Claim(f.worker, api.CameraJobClaimRequest_builder{Ref: f.job, ExpectedVersion: f.read().GetDateUpdated(), OperationKey: f.op(), LeaseSeconds: 30}.Build())
}

func (f *retryFixture) report(j *api.CameraJob, stage api.CameraJobStage, code string, after *int64) (*api.CameraJob, error) {
	return f.core.CameraJob().Report(f.worker, api.CameraJobReportRequest_builder{Ref: f.job, ExpectedVersion: j.GetDateUpdated(), OperationKey: f.op(),
		LeaseGeneration: j.GetLeaseGeneration(), AssignmentGeneration: j.GetAssignmentGeneration(), Stage: stage, Observed: api.CameraJobObservation_builder{Code: code}.Build(), RetryAfterMs: after}.Build())
}

func (f *retryFixture) offered() bool {
	f.t.Helper()
	v, err := f.core.CameraWorker().Poll(f.worker, api.CameraWorkerPollRequest_builder{}.Build())
	require.NoError(f.t, err)
	require.Len(f.t, v.GetAssignments(), 1)
	return len(v.GetJobs()) == 1
}

func onBoth(t *testing.T, test func(*testing.T, *retryFixture)) {
	t.Run("SQLite", func(t *testing.T) { test(t, newRetryFixture(t, newCapFixture(t))) })
	t.Run("PostgreSQL", func(t *testing.T) { test(t, newRetryFixture(t, newCapFixtureOn(t, pgConfig(t)))) })
}

func TestCameraJobFailuresBackOffThenParkUntilResumed(t *testing.T) {
	onBoth(t, func(t *testing.T, f *retryFixture) {
		const waiting = api.CameraJobStage_CAMERA_JOB_STAGE_WAITING
		minute := time.Minute.Milliseconds()
		for n := int32(1); n <= cameraJobMaxFailures; n++ {
			require.True(t, f.offered())
			j, err := f.claim()
			require.NoError(t, err)
			j, err = f.report(j, waiting, "media_mismatch", &minute)
			require.NoError(t, err)
			require.Equal(t, waiting, j.GetStage())
			require.Equal(t, n, j.GetRetry().GetFailures())
			require.Equal(t, "media_mismatch", j.GetRetry().GetCode())
			require.True(t, j.GetRetry().GetDateFailed().AsTime().Equal(f.now))
			require.False(t, f.offered(), "a failed job is not offered before it is due")
			_, err = f.claim()
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			_, err = f.report(f.read(), waiting, "late", nil)
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "the failed execution's lease is over")
			if n < cameraJobMaxFailures {
				require.False(t, j.GetRetry().GetParked())
				require.True(t, j.GetRetry().GetDateNext().AsTime().Equal(f.now.Add(time.Minute)))
			}
			f.now = f.now.Add(time.Minute)
		}
		require.True(t, f.read().GetRetry().GetParked())
		require.Nil(t, f.read().GetRetry().GetDateNext())
		f.now = f.now.Add(48 * time.Hour)
		require.False(t, f.offered(), "time alone does not resume a parked job")

		resume := api.CameraJobResumeRequest_builder{Ref: f.job}.Build()
		_, err := f.core.CameraJob().Resume(f.worker, resume)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "a Worker cannot resume its own job")
		j, err := f.core.CameraJob().Resume(f.person, resume)
		require.NoError(t, err)
		require.Nil(t, j.GetRetry())
		require.Equal(t, waiting, j.GetStage())
		_, err = f.core.CameraJob().Resume(f.person, resume)
		require.NoError(t, err, "resuming again changes nothing")
		require.True(t, f.offered())
		_, err = f.claim()
		require.NoError(t, err)
	})
}

func TestCameraJobFailureReportIsBounded(t *testing.T) {
	f := newRetryFixture(t, newCapFixture(t))
	j, err := f.claim()
	require.NoError(t, err)
	negative, week, second := int64(-1), int64(7*24*3600*1000), int64(1000)
	for _, tt := range []struct {
		stage api.CameraJobStage
		code  string
		after *int64
	}{
		{api.CameraJobStage_CAMERA_JOB_STAGE_WAITING, "failed", &negative},
		{api.CameraJobStage_CAMERA_JOB_STAGE_WAITING, "failed", &week},
		{api.CameraJobStage_CAMERA_JOB_STAGE_WAITING, "", &second},
		{api.CameraJobStage_CAMERA_JOB_STAGE_FAILED, "failed", &second},
	} {
		_, err := f.report(j, tt.stage, tt.code, tt.after)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	require.Nil(t, f.read().GetRetry())
}

func TestCameraJobCancelFencesItsWorkerAndLeavesTheRecording(t *testing.T) {
	onBoth(t, func(t *testing.T, f *retryFixture) {
		ctx := t.Context()
		binding := func() *api.CameraBinding {
			v, err := f.sink.CameraBinding().Get(ctx, api.CameraBindingGetRequest_builder{Ref: f.binding}.Build())
			require.NoError(t, err)
			return v
		}
		assignment := func() *api.CameraAssignment {
			v, err := f.sink.CameraAssignment().Get(ctx, api.CameraAssignmentGetRequest_builder{Ref: f.assigned}.Build())
			require.NoError(t, err)
			return v
		}
		bound, assigned := binding(), assignment()
		stale := f.read().GetDateUpdated()
		running, err := f.claim()
		require.NoError(t, err)

		_, err = f.core.CameraJob().Cancel(f.worker, api.CameraJobCancelRequest_builder{Ref: f.job}.Build())
		require.Equal(t, codes.PermissionDenied, status.Code(err), "canceling is an operator's")
		_, err = f.core.CameraJob().Cancel(f.person, api.CameraJobCancelRequest_builder{Ref: f.job, ExpectedVersion: stale}.Build())
		require.Equal(t, codes.Aborted, status.Code(err), "a version that is given is checked")
		cancel := api.CameraJobCancelRequest_builder{Ref: f.job}.Build()
		j, err := f.core.CameraJob().Cancel(f.person, cancel)
		require.NoError(t, err)
		require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, j.GetStage())
		again, err := f.core.CameraJob().Cancel(f.person, cancel)
		require.NoError(t, err)
		require.True(t, proto.Equal(j, again), "canceling again changes nothing")

		_, err = f.core.CameraWorker().CheckJob(f.worker, api.CameraWorkerCheckJobRequest_builder{Ref: f.job, LeaseGeneration: running.GetLeaseGeneration(), AssignmentGeneration: 1}.Build())
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		_, err = f.report(j, api.CameraJobStage_CAMERA_JOB_STAGE_VERIFYING, "late", nil)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		_, err = f.claim()
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		_, err = f.core.CameraJob().Resume(f.person, api.CameraJobResumeRequest_builder{Ref: f.job}.Build())
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.False(t, f.offered())

		require.True(t, proto.Equal(bound, binding()), "the binding goes on collecting what it did")
		require.True(t, proto.Equal(assigned, assignment()), "nothing is published")
	})
}
