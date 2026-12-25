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
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// managedCamera is one synthetic camera that an edge enrolled by a policy that
// lets the control plane put its settings back.
type managedCamera struct {
	t        *testing.T
	ctx      context.Context
	admin    *grpc.ClientConn
	media    *cameratest.RTSPCamera
	onvif    *cameratest.ONVIFCamera
	enrolled *api.CameraJob
}

// enrollManagedCamera enrolls a camera set to found under a preset that asks for
// approved, or else for each of alternatives. most, when not zero, is all its
// light lets it deliver.
func enrollManagedCamera(t *testing.T, ctx context.Context, found, approved cameramodel.MediaProfile, alternatives []float64, most float64) *managedCamera {
	t.Helper()
	_, _ = exportPlaybackTools(t)
	c := start(t)
	admin := c.dial("@acme/admin")
	smallLaminae(t, ctx, c)
	set := sourceCatalogSet(t, admin, "reconcile")
	modes := []cameramodel.MediaProfile{found, approved}
	var candidates []*api.CameraPresetSettings
	for _, fps := range alternatives {
		mode := approved
		mode.FPS = fps
		modes = append(modes, mode)
		candidates = append(candidates, api.CameraPresetSettings_builder{Video: api.CameraPresetVideo_builder{Fps: fps}.Build()}.Build())
	}
	const username, password = "fixture-manager", "fixture-password"
	media := cameratest.ServeRTSPCamera(t, cameratest.RTSPOptions{Profile: found, Username: username, Password: password})
	media.Dim(most)
	onvif := cameratest.ServeONVIFWithOptions(t, media.Profile(), cameratest.ONVIFOptions{Media: media, Modes: modes, Identity: cameratest.CameraIdentity{Manufacturer: "Synthetic", Model: "Reconcile", Serial: "reconcile-camera", DiscoveryID: "urn:uuid:00000000-0000-4000-8000-000000000364"}})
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
	if len(candidates) > 0 {
		rule.SetAlternatives(api.CameraPresetAlternatives_builder{Candidates: candidates}.Build())
	}
	preset, err := api.NewCameraPresetServiceClient(admin).Create(ctx, cameraPolicyPresetRequest("reconcile-main", "1", rule))
	require.NoError(t, err)
	create := cameraPolicyCreateRequest(network, preset, "reconcile", "1")
	create.GetEnrollment().SetReconcile(api.CameraReconcilePolicy_builder{MaxAttempts: 3, RetrySeconds: 60}.Build())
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

	x := &managedCamera{t: t, ctx: ctx, admin: admin, media: media, onvif: onvif}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		call, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if rows, err := api.NewCameraJobServiceClient(admin).List(call, api.CameraJobListRequest_builder{}.Build()); err == nil {
			for _, j := range rows.GetItems() {
				t.Logf("job %s stage=%v code=%s progress=%s", j.GetRequestKey(), j.GetStage(), j.GetObserved().GetCode(), j.GetObserved().GetProgress().GetStage())
			}
		}
	})
	require.Eventually(t, func() bool {
		rows := x.jobs()
		return len(rows) == 1 && rows[0].GetStage() == api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE
	}, 100*time.Second, 200*time.Millisecond, "enrolled")
	x.enrolled = x.jobs()[0]
	return x
}

func (x *managedCamera) jobs() []*api.CameraJob {
	x.t.Helper()
	rows, err := api.NewCameraJobServiceClient(x.admin).List(x.ctx, api.CameraJobListRequest_builder{}.Build())
	require.NoError(x.t, err)
	return rows.GetItems()
}

func (x *managedCamera) job(id []byte) *api.CameraJob {
	x.t.Helper()
	j, err := api.NewCameraJobServiceClient(x.admin).Get(x.ctx, api.CameraJobGetRequest_builder{Ref: api.CameraJobRef_builder{Id: id}.Build()}.Build())
	require.NoError(x.t, err)
	return j
}

func (x *managedCamera) binding() *api.CameraBinding {
	x.t.Helper()
	b, err := api.NewCameraBindingServiceClient(x.admin).Get(x.ctx, api.CameraBindingGetRequest_builder{Ref: api.CameraBindingRef_builder{Id: x.enrolled.GetBinding().GetId()}.Build()}.Build())
	require.NoError(x.t, err)
	return b
}

func (x *managedCamera) writes() int {
	n, _ := x.onvif.Writes()
	return n
}

// settles waits for the current episode, or the one that just ended, to come to
// code, and answers the binding with that episode.
func (x *managedCamera) settles(d time.Duration, code string) (*api.CameraBinding, *api.CameraMediaHealth) {
	x.t.Helper()
	var b *api.CameraBinding
	var episode *api.CameraMediaHealth
	if !assertEventually(d, func() bool {
		b = x.binding()
		if episode = b.GetMedia(); episode.GetEnded() != nil {
			episode = episode.GetEnded()
		}
		return episode.GetReconcile().GetCode() == code
	}) {
		x.t.Fatalf("media never came to %q: %v", code, b.GetMedia())
	}
	return b, episode
}

func (x *managedCamera) conforms() {
	x.t.Helper()
	require.True(x.t, assertEventually(time.Minute, func() bool { return x.binding().GetMedia().GetState() == "conforming" }), "conforming")
}

// watched decodes the camera's live video of its applied capture.
func (x *managedCamera) watched(b *api.CameraBinding) {
	x.t.Helper()
	live := lifecycleLive(x.t, x.admin, b)
	_, err := mediaprobe.Probe(x.ctx, mediaprobe.Options{}, mediaprobe.Endpoint{URL: live.GetWhepUrl(), Token: live.GetViewToken(), ExpectedEpoch: b.GetAppliedApplication().GetCaptureEpoch()})
	require.NoError(x.t, err, "live")
}

// A managed camera's settings are changed behind the control plane's back, and
// are put back: one job, one write, the same Source, live and recording again.
// Then a dark scene slows the same camera with its settings as they were: it is
// read, and neither written nor reconnected. Then both at once: the settings are
// put back and published, and the next look finds that only the scene is left
// (docs/camera-policy.md, "Reconciling drift").
func TestCameraReconcileRepairsSettingsAndLeavesTheSceneAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	approved := cameramodel.MediaProfile{Token: "main", Codec: "h264", Width: 320, Height: 180, FPS: 10, Bitrate: 1_000_000, GOP: 10}
	changed := approved
	changed.FPS, changed.GOP = 15, 15
	x := enrollManagedCamera(t, ctx, approved, approved, nil, 0)
	admin, media, onvif, enrolled := x.admin, x.media, x.onvif, x.enrolled
	before := x.binding()
	first := lifecycleCommitted(t, admin, before)
	written := x.writes()

	// Somebody sets the camera to 15 fps in its own app.
	require.NoError(t, media.SetProfile(ctx, changed))
	onvif.SetVideo(media.Profile())
	media.Disconnect()
	after, episode := x.settles(2*time.Minute, "repaired")
	_, activations := onvif.Writes()
	require.Equal(t, written+1, x.writes(), "one write")
	require.Zero(t, activations)
	require.InDelta(t, approved.FPS, media.Profile().FPS, 0)
	require.InDelta(t, changed.FPS, episode.GetReconcile().GetReadback().GetFps(), 0, "what it had been set to")
	require.True(t, after.GetMedia().GetReconcile().GetRecent()[0].GetWrote())
	require.Len(t, x.jobs(), 2, "one job")
	repair := x.job(episode.GetReconcile().GetJobId())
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
	x.conforms()
	require.Empty(t, x.binding().GetMedia().GetFields())
	require.Empty(t, x.binding().GetMedia().GetReconcile().GetCode())
	connections := media.Connections()
	written = x.writes()
	media.Dim(6)
	dark, episode := x.settles(2*time.Minute, provision.ConfigurationMatches)
	require.Equal(t, "mismatch", episode.GetState())
	require.Contains(t, episode.GetFields(), "fps")
	require.InDelta(t, approved.FPS, episode.GetReconcile().GetReadback().GetFps(), 0)
	require.InDelta(t, 6, episode.GetMeasured().GetProfile().GetFps(), 0.6)
	require.Equal(t, written, x.writes(), "a camera that is set right is not written")
	require.Equal(t, connections, media.Connections(), "nor is its capture cut")
	require.Equal(t, after.GetAppliedApplication().GetCaptureEpoch(), dark.GetAppliedApplication().GetCaptureEpoch())
	require.Equal(t, after.GetDesired().GetRevision(), dark.GetDesired().GetRevision())
	x.watched(dark)

	media.Dim(0)
	x.conforms()
	require.Len(t, x.jobs(), 3)

	// Somebody changes the settings again, and it is dark as well.
	require.NoError(t, media.SetProfile(ctx, changed))
	onvif.SetVideo(media.Profile())
	media.Dim(6)
	media.Disconnect()
	again, episode := x.settles(4*time.Minute, "repaired")
	attempt := x.job(episode.GetReconcile().GetJobId())
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE, attempt.GetStage())
	require.InDelta(t, changed.FPS, episode.GetReconcile().GetReadback().GetFps(), 0)
	require.Zero(t, attempt.GetObserved().GetProgress().GetCandidateIndex())
	require.Len(t, attempt.GetObserved().GetWarnings(), 1)
	warning := attempt.GetObserved().GetWarnings()[0]
	require.Equal(t, provision.CodeMediaRateReduced, warning.GetCode())
	require.Equal(t, "10", warning.GetRequested())
	require.Equal(t, written+1, x.writes())
	require.InDelta(t, approved.FPS, media.Profile().FPS, 0)
	require.InDelta(t, approved.FPS, again.GetDesired().GetProfile().GetFps(), 0)
	require.Equal(t, attempt.GetPublishedRevision(), again.GetDesired().GetRevision())
	x.watched(again)
	x.settles(3*time.Minute, provision.ConfigurationMatches)
	require.Equal(t, written+1, x.writes(), "what is left is the scene's")
}

// A camera enrolled in the dark delivers 20 of the 30 fps it is set to. It is
// published as asked, not stepped down for good, and is live and recorded; its
// health says what it delivers until the light is back (#397).
func TestCameraEnrolledInTheDarkKeepsTheRequestedRate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	approved := cameramodel.MediaProfile{Token: "main", Codec: "h264", Width: 320, Height: 180, FPS: 30, Bitrate: 1_000_000, GOP: 30}
	found := approved
	found.FPS = 15
	x := enrollManagedCamera(t, ctx, found, approved, []float64{25, 15}, 20)
	require.Zero(t, x.enrolled.GetObserved().GetProgress().GetCandidateIndex())
	require.Len(t, x.enrolled.GetObserved().GetWarnings(), 1)
	warning := x.enrolled.GetObserved().GetWarnings()[0]
	require.Equal(t, provision.CodeMediaRateReduced, warning.GetCode())
	require.Equal(t, cameramodel.PresetFieldFPS, warning.GetField())
	require.Equal(t, "30", warning.GetRequested())
	require.Equal(t, 1, x.writes())
	require.InDelta(t, 30, x.media.Profile().FPS, 0)
	b := x.binding()
	require.InDelta(t, 30, b.GetDesired().GetProfile().GetFps(), 0)
	require.InDelta(t, 20, b.GetAppliedApplication().GetMedia().GetProfile().GetFps(), 2)
	x.watched(b)
	lifecycleCommitted(t, x.admin, b)
	connections := x.media.Connections()

	dark, episode := x.settles(2*time.Minute, provision.ConfigurationMatches)
	require.Equal(t, "mismatch", dark.GetMedia().GetState())
	require.Contains(t, episode.GetFields(), "fps")
	require.InDelta(t, 30, episode.GetExpected().GetFps(), 0)
	require.InDelta(t, 20, episode.GetMeasured().GetProfile().GetFps(), 2)
	require.Equal(t, 1, x.writes(), "it was read and not written")
	jobs := len(x.jobs())

	x.media.Dim(0)
	x.conforms()
	light := x.binding()
	require.InDelta(t, 30, light.GetMedia().GetMeasured().GetProfile().GetFps(), 1.5)
	require.Len(t, x.jobs(), jobs, "by itself")
	require.Equal(t, 1, x.writes())
	require.Equal(t, connections, x.media.Connections())
	require.Equal(t, b.GetAppliedApplication().GetCaptureEpoch(), light.GetAppliedApplication().GetCaptureEpoch())
	require.Equal(t, b.GetDesired().GetRevision(), light.GetDesired().GetRevision())
}

func assertEventually(d time.Duration, f func() bool) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if f() {
			return true
		}
	}
	return false
}
