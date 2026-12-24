package cameraworker

import (
	"context"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/provision"
)

// Provisioner adapts the standalone portable engine to a CP-leased execution.
// Auth and publication remain injected so independent and combined roles use
// the same workflow without importing one another's machine authority.
type Provisioner struct {
	Devices   LeasedDevices
	Presets   api.CameraPresetServiceClient
	Auth      func(*Execution) camera.AuthProvider
	Publisher func(*Execution) provision.SourcePublisher
	// Images fetches firmware a preset requires. Without it such a device
	// is unsupported rather than upgraded.
	Images camera.FirmwareSource
	// TimeSyncWait and TimeSyncPoll are provision.Engine's; zero is its default.
	TimeSyncWait, TimeSyncPoll time.Duration
}

func (p Provisioner) Execute(ctx context.Context, e *Execution) error {
	if e == nil || p.Auth == nil || p.Publisher == nil {
		return camera.ErrInvalid
	}
	store := &JobStore{Execution: e}
	// Load before choosing the request so historical authenticated identity,
	// pinning and intent survive a replacement process. Load rebinds only the
	// authorized delivery scope and latest endpoint hints.
	q, err := store.Request(ctx)
	if err != nil {
		return err
	}
	d := p.Devices
	d.Execution = e
	engine := provision.Engine{Store: store, Auth: p.Auth(e), Inspector: d, Configurator: d, Bootstrapper: d, Verifier: d, Initializer: d, Presets: JobPresets{Execution: e, Client: p.Presets}, Publisher: p.Publisher(e), Firmware: d, Images: p.Images, TLSObserver: d, Clock: d, TimeSyncWait: p.TimeSyncWait, TimeSyncPoll: p.TimeSyncPoll}
	engine.Reconcile = reconcile(e.Snapshot().GetJob().GetInputs().GetReconcile())
	_, err = engine.Execute(ctx, q, true)
	if engine.Reconcile != nil && settled(e.Snapshot().GetJob().GetStage()) {
		// The checkpoint ended the job with its outcome, so there is no
		// failure left to report for another try (outcome.go): the CP decides
		// when there is another repair. One that is still unfinished, cut off
		// or published and not yet ready, is tried again like any job.
		return nil
	}
	return err
}

func reconcile(in *api.CameraReconcileInputs) *provision.Reconcile {
	if in == nil {
		return nil
	}
	p := in.GetProfile()
	return &provision.Reconcile{
		Approved:         camera.MediaProfile{Codec: p.GetCodec(), Width: int(p.GetWidth()), Height: int(p.GetHeight()), FPS: p.GetFps(), Bitrate: p.GetMaxBitrateBps()},
		KeyframeInterval: time.Duration(p.GetKeyframeIntervalMs()) * time.Millisecond,
	}
}

func settled(v api.CameraJobStage) bool {
	return v == api.CameraJobStage_CAMERA_JOB_STAGE_ACTIVE || v == api.CameraJobStage_CAMERA_JOB_STAGE_FAILED || v == api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED
}
