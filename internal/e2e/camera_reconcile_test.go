package e2e_test

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/lesomnus/shale/api"
	cameramodel "github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/discovery"
	"github.com/lesomnus/shale/internal/cameratest"
	"github.com/lesomnus/shale/internal/cameraworker"
	"github.com/lesomnus/shale/internal/edge"
	"github.com/lesomnus/shale/internal/mediaprobe"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/provision"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// A managed camera's settings are changed behind the control plane's back, and
// are put back: one job, one write, the same Source, live and recording again.
// Then a dark scene slows the same camera with its settings as they were: it is
// read, and neither written nor reconnected. Then both at once: the settings are
// put back, and the job fails with what was measured, without a retry, an
// alternative or a publication (docs/camera-policy.md, "Reconciling drift").
func TestCameraReconcileRepairsSettingsAndLeavesTheSceneAlone(t *testing.T) {
	_, _ = exportPlaybackTools(t)
	c := start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	admin := c.dial("@acme/admin")
	smallLaminae(t, ctx, c)
	set := sourceCatalogSet(t, admin, "reconcile")
	approved := cameramodel.MediaProfile{Token: "main", Codec: "h264", Width: 320, Height: 180, FPS: 10, Bitrate: 1_000_000, GOP: 10}
	changed := approved
	changed.FPS, changed.GOP = 15, 15
	const username, password = "fixture-manager", "fixture-password"
	media := cameratest.ServeRTSPCamera(t, cameratest.RTSPOptions{Profile: approved, Username: username, Password: password})
	onvif := cameratest.ServeONVIFWithOptions(t, media.Profile(), cameratest.ONVIFOptions{Media: media, Modes: []cameramodel.MediaProfile{approved, changed}, Identity: cameratest.CameraIdentity{Manufacturer: "Synthetic", Model: "Reconcile", Serial: "reconcile-camera", DiscoveryID: "urn:uuid:00000000-0000-4000-8000-000000000364"}})
	onvif.RequireCredentials(username, password)
	target := onvif.ServeProbe(t, "127.0.0.1:0")
	state, logs := t.TempDir(), &lifecycleLog{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- edge.Run(run, edge.Config{
			Producer:      &producer.Config{StateDir: filepath.Join(state, "producer"), Cp: "http://" + c.running.TenantAddr, Tenant: "acme", Dev: true, Mode: api.UploadMode_UPLOAD_MODE_LIVE, SegmentDuration: 4 * time.Second, HeartbeatInterval: 200 * time.Millisecond, AllocationHorizon: time.Minute, Buffer: 64 << 20, DrainTimeout: 5 * time.Second, MediaSettle: 8 * time.Second, MediaRepeat: 8 * time.Second, Log: log},
			Worker:        &cameraworker.Config{StateDir: filepath.Join(state, "worker"), Cp: "http://" + c.running.TenantAddr, Tenant: "acme", Dev: true, HardwareID: "reconcile-worker", HeartbeatInterval: 200 * time.Millisecond, RetryInterval: 100 * time.Millisecond, LeaseSeconds: 300, DiscoveryInterval: time.Second, DiscoveryTimeout: 400 * time.Millisecond, Discoverer: discovery.Discoverer{Target: target}, Log: log},
			RetryInterval: 100 * time.Millisecond, Log: log,
		})
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("managed edge outlived cancellation")
		}
		if t.Failed() {
			t.Logf("edge log: %s", logs.text())
		}
	})

	host := adoptProducer(t, ctx, api.NewProducerServiceClient(admin), set)
	workers := api.NewCameraWorkerServiceClient(admin)
	var worker *api.CameraWorker
	require.Eventually(t, func() bool {
		rows, err := workers.List(ctx, api.CameraWorkerListRequest_builder{}.Build())
		if err != nil || len(rows.GetItems()) != 1 {
			return false
		}
		worker = rows.GetItems()[0]
		return true
	}, 30*time.Second, 100*time.Millisecond)
	_, err := workers.Adopt(ctx, api.CameraWorkerAdoptRequest_builder{Ref: api.CameraWorkerRef_builder{Id: worker.GetId()}.Build(), Alias: "reconcile-worker"}.Build())
	require.NoError(t, err)
	network, err := api.NewCameraNetworkServiceClient(admin).Configure(ctx, api.CameraNetworkConfigureRequest_builder{Tenant: api.TenantRef_builder{Id: set.GetTenant().GetId()}.Build(), Alias: "reconcile-lan", Cidrs: []string{"127.0.0.0/8"}, InterfaceHint: "lo", Multicast: true}.Build())
	require.NoError(t, err)
	_, err = api.NewCameraAssignmentServiceClient(admin).Assign(ctx, api.CameraAssignmentAssignRequest_builder{Network: api.CameraNetworkRef_builder{Id: network.GetId()}.Build(), Producer: api.ProducerRef_builder{Id: host.GetId()}.Build(), WorkerSlot: "reconcile", WorkerId: worker.GetId()}.Build())
	require.NoError(t, err)
	rule := api.CameraPresetRule_builder{Id: "main", Scope: api.CameraPresetScope_builder{TenantId: cameraPolicyID(t, set.GetTenant().GetId())}.Build(), Settings: api.CameraPresetSettings_builder{Video: api.CameraPresetVideo_builder{Codec: "h264", Width: int32(approved.Width), Height: int32(approved.Height), Fps: approved.FPS, BitrateBps: approved.Bitrate, GopFrames: int32(approved.GOP)}.Build(), Preserve: []string{cameramodel.PresetFieldProfile}}.Build()}.Build()
	preset, err := api.NewCameraPresetServiceClient(admin).Create(ctx, cameraPolicyPresetRequest("reconcile-main", "1", rule))
	require.NoError(t, err)
	create := cameraPolicyCreateRequest(network, preset, "reconcile", "1")
	create.GetEnrollment().SetReconcile(api.CameraReconcilePolicy_builder{MaxAttempts: 2, RetrySeconds: 60}.Build())
	policies := api.NewCameraPolicyServiceClient(admin)
	policy, err := policies.Create(ctx, create)
	require.NoError(t, err)
	_, err = policies.Activate(ctx, api.CameraPolicyActivateRequest_builder{Ref: api.CameraPolicyRef_builder{Id: policy.GetId()}.Build(), ExpectedNetworkVersion: network.GetDateUpdated()}.Build())
	require.NoError(t, err)
	var device *api.CameraDevice
	require.Eventually(t, func() bool {
		rows, err := api.NewCameraDeviceServiceClient(admin).List(ctx, api.CameraDeviceListRequest_builder{}.Build())
		if err != nil || len(rows.GetItems()) != 1 {
			return false
		}
		device = rows.GetItems()[0]
		return device.GetEnrollment().GetCode() == "credentials_unavailable"
	}, 20*time.Second, 100*time.Millisecond)
	material := credentialPayload(t, username, password)
	defer clear(material)
	_, err = api.NewCameraCredentialServiceClient(admin).Import(ctx, api.CameraCredentialImportRequest_builder{Device: api.CameraDeviceRef_builder{Id: device.GetId()}.Build(), Purpose: "management", IntentKey: "installed", Access: "configure", Material: material}.Build())
	require.NoError(t, err)

	jobs := api.NewCameraJobServiceClient(admin)
	list := func() []*api.CameraJob {
		rows, err := jobs.List(ctx, api.CameraJobListRequest_builder{}.Build())
		require.NoError(t, err)
		return rows.GetItems()
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		call, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if rows, err := jobs.List(call, api.CameraJobListRequest_builder{}.Build()); err == nil {
			for _, j := range rows.GetItems() {
				t.Logf("job %s stage=%v code=%s progress=%s", j.GetRequestKey(), j.GetStage(), j.GetObserved().GetCode(), j.GetObserved().GetProgress().GetStage())
			}
		}
	})
	require.Eventually(t, func() bool {
		rows := list()
		return len(rows) == 1 && rows[0].GetStage() == api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE
	}, 100*time.Second, 200*time.Millisecond, "enrolled")
	enrolled := list()[0]
	bindings := api.NewCameraBindingServiceClient(admin)
	binding := func() *api.CameraBinding {
		b, err := bindings.Get(ctx, api.CameraBindingGetRequest_builder{Ref: api.CameraBindingRef_builder{Id: enrolled.GetBinding().GetId()}.Build()}.Build())
		require.NoError(t, err)
		return b
	}
	settles := func(d time.Duration, code string) *api.CameraBinding {
		t.Helper()
		var b *api.CameraBinding
		if !assertEventually(d, func() bool { b = binding(); return b.GetMedia().GetReconcile().GetCode() == code }) {
			t.Fatalf("media never came to %q: %v", code, b.GetMedia())
		}
		return b
	}
	before := binding()
	first := lifecycleCommitted(t, admin, before)
	written, _ := onvif.Writes()

	// Somebody sets the camera to 15 fps in its own app.
	require.NoError(t, media.SetProfile(ctx, changed))
	onvif.SetVideo(media.Profile())
	media.Disconnect()
	after := settles(2*time.Minute, "repaired")
	now, activations := onvif.Writes()
	require.Equal(t, written+1, now, "one write")
	require.Zero(t, activations)
	require.InDelta(t, approved.FPS, media.Profile().FPS, 0)
	require.InDelta(t, changed.FPS, after.GetMedia().GetReconcile().GetReadback().GetFps(), 0, "what it had been set to")
	require.True(t, after.GetMedia().GetReconcile().GetRecent()[0].GetWrote())
	require.Len(t, list(), 2, "one job")
	repair, err := jobs.Get(ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: after.GetMedia().GetReconcile().GetJobId()}.Build()}.Build())
	require.NoError(t, err)
	require.True(t, proto.Equal(enrolled.GetInputs().GetManagementCredential(), repair.GetInputs().GetManagementCredential()))
	require.Equal(t, repair.GetPublishedRevision(), after.GetDesired().GetRevision())
	require.Greater(t, repair.GetObserved().GetLiveDecodedFrames(), int64(1), "its own live frames were decoded")
	require.Equal(t, before.GetSource().GetId(), after.GetSource().GetId())
	require.InDelta(t, approved.FPS, after.GetDesired().GetProfile().GetFps(), 0)
	require.NotEqual(t, before.GetAppliedApplication().GetCaptureEpoch(), after.GetAppliedApplication().GetCaptureEpoch())
	second := lifecycleCommitted(t, admin, after, first)
	require.Equal(t, after.GetAppliedApplication().GetCaptureEpoch(), second.GetCaptureEpoch())
	kept, err := api.NewLaminaServiceClient(admin).Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: first.GetId()}.Build()}.Build())
	require.NoError(t, err)
	require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, kept.GetState(), "what was recorded before stays")

	// The lights go out: fewer frames, and the settings as they were.
	written, _ = onvif.Writes()
	connections := media.Connections()
	media.Drift(6)
	dark := settles(2*time.Minute, provision.ConfigurationMatches)
	require.Equal(t, "mismatch", dark.GetMedia().GetState())
	require.Contains(t, dark.GetMedia().GetFields(), "fps")
	require.InDelta(t, approved.FPS, dark.GetMedia().GetReconcile().GetReadback().GetFps(), 0)
	require.InDelta(t, 6, dark.GetMedia().GetMeasured().GetProfile().GetFps(), 0.6)
	now, _ = onvif.Writes()
	require.Equal(t, written, now, "a camera that is set right is not written")
	require.Equal(t, connections, media.Connections(), "nor is its capture cut")
	require.Equal(t, after.GetAppliedApplication().GetCaptureEpoch(), dark.GetAppliedApplication().GetCaptureEpoch())
	require.Equal(t, after.GetDesired().GetRevision(), dark.GetDesired().GetRevision())
	live := lifecycleLive(t, admin, dark)
	_, err = mediaprobe.Probe(ctx, mediaprobe.Options{}, mediaprobe.Endpoint{URL: live.GetWhepUrl(), Token: live.GetViewToken(), ExpectedEpoch: dark.GetAppliedApplication().GetCaptureEpoch()})
	require.NoError(t, err, "it is live in the dark")

	media.Drift(approved.FPS)
	require.True(t, assertEventually(time.Minute, func() bool { return binding().GetMedia().GetState() == "conforming" }), "and ends with the lights on")
	require.Len(t, list(), 3)

	// Somebody changes the settings again, and it is dark as well.
	written, _ = onvif.Writes()
	require.NoError(t, media.SetProfile(ctx, changed))
	onvif.SetVideo(media.Profile())
	light, dim := context.WithCancel(ctx)
	defer dim()
	go func() {
		// Whatever the camera is set to, it delivers no more than this.
		for light.Err() == nil {
			media.Drift(6)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	media.Disconnect()
	failed := settles(4*time.Minute, "media_mismatch")
	require.Len(t, list(), 4)
	attempt, err := jobs.Get(ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: failed.GetMedia().GetReconcile().GetJobId()}.Build()}.Build())
	require.NoError(t, err)
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_FAILED, attempt.GetStage())
	require.Nil(t, attempt.GetRetry(), "its episode's attempts bound it, not a back-off")
	require.Zero(t, attempt.GetPublishedRevision())
	require.Zero(t, attempt.GetObserved().GetProgress().GetCandidateIndex())
	said := map[string]string{}
	for _, w := range attempt.GetObserved().GetWarnings() {
		require.Equal(t, "media_mismatch", w.GetCode())
		said[w.GetField()] = w.GetRequested()
	}
	require.Equal(t, "10", said[cameramodel.PresetFieldFPS])
	now, _ = onvif.Writes()
	require.Equal(t, written+1, now, "the write stands")
	require.InDelta(t, approved.FPS, media.Profile().FPS, 0)
	require.Equal(t, dark.GetDesired().GetRevision(), failed.GetDesired().GetRevision(), "and nothing is published")
}

func assertEventually(d time.Duration, f func() bool) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if f() {
			return true
		}
	}
	return false
}
