package e2e_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/shale/api"
	cameramodel "github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/cameraworker"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/provision"
	publication "github.com/lesomnus/shale/provision/source"
	"github.com/lesomnus/shale/source"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// racingDevice accepts any frame rate and delivers no fewer frames than least.
type racingDevice struct {
	*checkpointDevice
	mu    sync.Mutex
	least float64
}

func (d *racingDevice) slow(fps float64) { d.mu.Lock(); defer d.mu.Unlock(); d.least = fps }

func (d *racingDevice) Verify(ctx context.Context, r cameramodel.MediaRequest) (cameramodel.VerifiedState, error) {
	d.mu.Lock()
	least := d.least
	d.mu.Unlock()
	if r.Desired.FPS*1.15 < least {
		return cameramodel.VerifiedState{}, &cameramodel.MediaMismatchError{Differences: []cameramodel.MediaDifference{{Field: cameramodel.PresetFieldFPS, Expected: strconv.FormatFloat(r.Desired.FPS, 'f', -1, 64), Measured: strconv.FormatFloat(least, 'f', -1, 64)}}}
	}
	return d.checkpointDevice.Verify(ctx, r)
}

// A camera whose measured rate is above what it is set to (#387): every alternative is tried
// in order, the job records what was measured and backs off without ending its
// Worker's session, a later try publishes the alternative with a warning, and
// canceling the job then leaves what was published in place.
func TestCameraJobMeasuredMismatchFallsBackBacksOffAndCancels(t *testing.T) {
	server, cp, admin, ctx := cameraPolicyControl(t)
	worker, _, agent := cameraWorkerMachine(t, ctx, server, cp, admin, "racing-worker", nil)
	rule := cameraPolicyRule("defaults", api.CameraPresetScope_builder{TenantId: cameraPolicyID(t, worker.GetTenant().GetId())}.Build())
	video := rule.GetSettings().GetVideo()
	video.SetWidth(640)
	video.SetHeight(360)
	video.SetFps(30)
	preset, err := api.NewCameraPresetServiceClient(admin).Create(ctx, cameraPolicyPresetRequest("racing-preset", "1", rule))
	require.NoError(t, err)
	ref := func(purpose string) *api.CameraCredentialReference {
		return api.CameraCredentialReference_builder{Provider: "fixture", Id: "racing-" + purpose, Version: "original", Purpose: purpose}.Build()
	}
	job := cameraWorkerJob(t, ctx, server, cp, admin, worker, "racing", nil, api.CameraJobInputs_builder{Preset: api.CameraRevisionReference_builder{Id: cameraPolicyID(t, preset.GetId()), Revision: preset.GetRevision()}.Build(), ManagementCredential: ref("management"), StreamingCredential: ref("streaming")}.Build())
	bindingRef := api.CameraBindingRef_builder{Id: job.GetBinding().GetId()}.Build()
	binding := func() *api.CameraBinding {
		v, err := api.NewCameraBindingServiceClient(admin).Get(ctx, api.CameraBindingGetRequest_builder{Ref: bindingRef}.Build())
		require.NoError(t, err)
		return v
	}
	device, err := api.NewCameraDeviceServiceClient(admin).Get(ctx, api.CameraDeviceGetRequest_builder{Ref: api.CameraDeviceRef_builder{Id: binding().GetDevice().GetId()}.Build()}.Build())
	require.NoError(t, err)
	_, err = api.NewCameraDeviceServiceClient(admin).Observe(ctx, api.CameraDeviceObserveRequest_builder{Ref: api.CameraDeviceRef_builder{Id: device.GetId()}.Build(), ExpectedVersion: device.GetDateUpdated(), Endpoints: []*api.CameraObservedEndpoint{api.CameraObservedEndpoint_builder{Uri: "http://192.0.2.20/onvif/device_service"}.Build()}}.Build())
	require.NoError(t, err)

	d := &racingDevice{least: 60, checkpointDevice: &checkpointDevice{frequency: 60, profile: cameramodel.MediaProfile{Token: "main", Codec: "h264", Width: 640, Height: 360, FPS: 30, Bitrate: 2_000_000, GOP: 30, StreamURI: "rtsp://192.0.2.20/stream"}}}
	runtime, err := cameraworker.New(cameraworker.Config{StateDir: agent.Store.Dir, Cp: cp, Tenant: "acme", HardwareID: "racing-worker", CaHash: pki.Fingerprint(server.CA.Cert), HeartbeatInterval: 100 * time.Millisecond, RetryInterval: 100 * time.Millisecond, LeaseSeconds: 30, Log: agent.Log, Executor: cameraworker.Provisioner{
		Devices: cameraworker.LeasedDevices{Inspector: d, Configurator: d, Initializer: d, Verifier: d},
		Auth:    func(*cameraworker.Execution) cameramodel.AuthProvider { return checkpointAuth{} },
		Publisher: func(e *cameraworker.Execution) provision.SourcePublisher {
			a := e.Snapshot().GetAssignment()
			return &publication.Publisher{AssignmentID: cameraPolicyID(t, a.GetId()), Scope: source.Scope{TenantID: cameraPolicyID(t, a.GetTenant().GetId()), SetID: cameraPolicyID(t, a.GetSet().GetId()), ProducerID: cameraPolicyID(t, a.GetProducer().GetId()), NetworkID: cameraPolicyID(t, a.GetNetwork().GetId())}, Committer: cameraworker.JobCommitter{Execution: e}, Observer: checkpointNotReady{}}
		},
	}})
	require.NoError(t, err)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runtime.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Worker did not stop")
		}
	})

	jobs := api.NewCameraJobServiceClient(admin)
	jobRef := api.CameraJobRef_builder{Id: job.GetId()}.Build()
	until := func(ok func(*api.CameraJob) bool) *api.CameraJob {
		t.Helper()
		for {
			v, err := jobs.Get(ctx, api.CameraJobGetRequest_builder{Ref: jobRef}.Build())
			require.NoError(t, err)
			if ok(v) {
				return v
			}
			select {
			case <-ctx.Done():
				t.Fatalf("the job did not get there: %v", v)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}

	racing := until(func(j *api.CameraJob) bool { return j.GetRetry().GetFailures() >= 2 })
	require.Equal(t, "media_mismatch", racing.GetRetry().GetCode())
	require.False(t, racing.GetRetry().GetParked())
	require.Equal(t, int32(1), racing.GetObserved().GetProgress().GetCandidateIndex())
	said := map[string][2]string{}
	for _, w := range racing.GetObserved().GetWarnings() {
		if w.GetField() == cameramodel.PresetFieldFPS {
			said[w.GetCode()] = [2]string{w.GetRequested(), w.GetApplied()}
		}
	}
	require.Equal(t, map[string][2]string{"preset_adjusted": {"30", "15"}, "media_mismatch": {"15", "60"}}, said)
	require.Nil(t, racing.GetDatePublished())

	d.slow(15)
	published := until(func(j *api.CameraJob) bool {
		return j.GetDatePublished() != nil && j.GetRetry().GetCode() == "media_not_ready"
	})
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_DEPLOYMENT_READY, published.GetStage())
	require.InDelta(t, 15, published.GetObserved().GetEffective().GetFps(), 1)
	for _, w := range published.GetObserved().GetWarnings() {
		require.Equal(t, "preset_adjusted", w.GetCode(), "a passed check leaves no mismatch")
	}

	before := binding()
	require.True(t, before.GetCollect())
	canceled, err := jobs.Cancel(ctx, api.CameraJobCancelRequest_builder{Ref: jobRef}.Build())
	require.NoError(t, err)
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, canceled.GetStage())
	time.Sleep(time.Second)
	after := until(func(*api.CameraJob) bool { return true })
	require.True(t, proto.Equal(canceled, after), "nothing executes a canceled job")
	require.True(t, proto.Equal(before, binding()), "the published camera goes on recording")
}
