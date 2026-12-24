package core

import (
	"context"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/z"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// cameraJobMaxFailures is how many executions in a row may fail before a
	// job is parked. With the Worker's default back-off that is about five
	// hours of tries.
	cameraJobMaxFailures = 16
	// cameraJobMaxDelay bounds the delay a Worker may ask for.
	cameraJobMaxDelay = 24 * time.Hour
)

// cameraReportedFailure checks a report that says its execution failed.
func cameraReportedFailure(r *api.CameraJobReportRequest) error {
	if !r.HasRetryAfterMs() {
		return nil
	}
	if v := r.GetRetryAfterMs(); v < 0 || v > cameraJobMaxDelay.Milliseconds() {
		return invalid("retry_after_ms", "a failed execution is tried again within a day")
	}
	if cameraTerminalStage(r.GetStage()) {
		return invalid("retry_after_ms", "a settled job is not tried again")
	}
	return cameraToken("code", r.GetObserved().GetCode())
}

// cameraRetryAfter counts one more failed execution. The CP keeps the count
// and its own clock says when the next may start; the Worker only proposes the
// delay its configuration asks for.
func cameraRetryAfter(prior *api.CameraJobRetry, code string, delay time.Duration, now time.Time) *api.CameraJobRetry {
	v := api.CameraJobRetry_builder{Failures: prior.GetFailures() + 1, Code: code, DateFailed: timestamppb.New(now)}.Build()
	if v.GetFailures() >= cameraJobMaxFailures {
		v.SetParked(true)
	} else {
		v.SetDateNext(timestamppb.New(now.Add(delay)))
	}
	return v
}

// cameraJobDue says whether an execution of j may start now.
func cameraJobDue(j *api.CameraJob, now time.Time) error {
	switch r := j.GetRetry(); {
	case r.GetParked():
		return failed("camera job is parked after repeated failures; resume or cancel it")
	case r.GetDateNext() != nil && r.GetDateNext().AsTime().After(now):
		return failed("camera job waits before its next execution; resume it to try now")
	}
	return nil
}

// operate runs one operator decision about an unfinished job under the locks
// every camera operation takes, and answers the row as a read gives it.
func (s coreCameraJob) operate(ctx context.Context, ref *api.CameraJobRef, version *timestamppb.Timestamp, change func(*api.CameraJob, time.Time) (*api.CameraJobPatchRequest, error)) (*api.CameraJob, error) {
	if _, err := cameraOperator(ctx); err != nil {
		return nil, err
	}
	var out *api.CameraJob
	err := s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		c := New(nx, s.d)
		j, _, _, _, err := c.cameraJobRows(ctx, ref)
		if err != nil {
			return err
		}
		if version != nil {
			if err := cameraVersion(version, j.GetDateUpdated()); err != nil {
				return err
			}
		}
		patch, err := change(j, c.d.now())
		if err != nil {
			return err
		}
		if patch == nil {
			out = j
			return nil
		}
		id := api.CameraJobRef_builder{Id: j.GetId()}.Build()
		patch.SetRef(id)
		patch.SetDateUpdated(j.GetDateUpdated())
		if _, err := nx.CameraJob().Patch(ctx, patch); err != nil {
			return err
		}
		out, err = nx.CameraJob().Get(ctx, api.CameraJobGetRequest_builder{Ref: id}.Build())
		return err
	})
	if err != nil {
		return nil, cameraConflict(err)
	}
	return out, nil
}

// Cancel settles an unfinished job and ends its lease, which fences whoever
// executes it before its next device step, report or publication. Unlike
// SetCollect it touches neither the binding nor the catalog: what the Producer
// records now, it goes on recording.
func (s coreCameraJob) Cancel(ctx context.Context, r *api.CameraJobCancelRequest) (*api.CameraJob, error) {
	if err := cameraMessage(r); err != nil {
		return nil, err
	}
	return s.operate(ctx, r.GetRef(), r.GetExpectedVersion(), func(j *api.CameraJob, now time.Time) (*api.CameraJobPatchRequest, error) {
		if j.GetStage() == api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED {
			return nil, nil
		}
		if cameraTerminalStage(j.GetStage()) {
			return nil, failed("a finished enrollment job cannot be canceled")
		}
		return api.CameraJobPatchRequest_builder{Stage: z.Ptr(api.CameraJobStage_CAMERA_JOB_STAGE_CANCELED), DateLeaseExpired: timestamppb.New(now)}.Build(), nil
	})
}

// Resume forgets a job's failures, so its Worker is offered it at once. The
// job keeps its pinned inputs, checkpoint, stage and selected alternative.
func (s coreCameraJob) Resume(ctx context.Context, r *api.CameraJobResumeRequest) (*api.CameraJob, error) {
	if err := cameraMessage(r); err != nil {
		return nil, err
	}
	return s.operate(ctx, r.GetRef(), r.GetExpectedVersion(), func(j *api.CameraJob, _ time.Time) (*api.CameraJobPatchRequest, error) {
		if cameraTerminalStage(j.GetStage()) {
			return nil, failed("a finished enrollment job cannot be resumed; enroll the binding again")
		}
		if j.GetRetry() == nil {
			return nil, nil
		}
		return api.CameraJobPatchRequest_builder{RetryNull: z.Ptr(true)}.Build(), nil
	})
}
