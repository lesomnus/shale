package cameraworker

import (
	"testing"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/provision"
	"github.com/stretchr/testify/require"
)

func TestReconcileJobWaitsForNobody(t *testing.T) {
	repair := func(stage api.CameraJobStage) *api.CameraJob {
		return api.CameraJob_builder{Stage: stage, Inputs: api.CameraJobInputs_builder{Reconcile: &api.CameraReconcileInputs{}}.Build()}.Build()
	}
	const claimed, ready = api.CameraJobStage_CAMERA_JOB_STAGE_CLAIMED, api.CameraJobStage_CAMERA_JOB_STAGE_DEPLOYMENT_READY
	for _, s := range []provision.Stage{provision.WaitingAuth, provision.WaitingInput, provision.Unsupported, provision.Failed, provision.Binding} {
		require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_FAILED, jobStage(provision.Run{Stage: s}, repair(claimed)), s)
		require.Equal(t, ready, jobStage(provision.Run{Stage: s}, repair(ready)), "a published repair is observed as any other")
		require.False(t, settled(jobStage(provision.Run{Stage: s}, api.CameraJob_builder{Stage: claimed}.Build())), "an enrollment waits")
	}
	require.Equal(t, api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED, jobStage(provision.Run{Stage: provision.Canceled}, repair(claimed)))
	require.Equal(t, claimed, jobStage(provision.Run{Stage: provision.Pending}, repair(claimed)), "one that was interrupted is resumed")
	require.Nil(t, reconcile(nil))
}
