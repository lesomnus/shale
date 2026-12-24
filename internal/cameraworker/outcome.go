package cameraworker

import (
	"context"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/provision"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// jobDelayCap is the longest a failed job waits before it is tried again,
// unless the configured retry_interval is longer.
const jobDelayCap = time.Hour

type outcomeKind int

const (
	// jobYielded: the executor returned without an error. An unfinished job
	// is resumed after a reconnect or restart.
	jobYielded outcomeKind = iota
	// jobDeferred: the job failed and the CP recorded it.
	jobDeferred
	// jobReleased: the grant ended under the execution, so nothing of it may
	// be recorded: the job was canceled, replaced or reassigned.
	jobReleased
)

// outcome is how one execution ended. err is set only when the session itself
// cannot go on; a job's failure never is that.
type outcome struct {
	kind outcomeKind
	err  error
}

// jobDelay doubles from the configured retry interval, never below it.
func jobDelay(base time.Duration, failures int32) time.Duration {
	delay := base
	for range failures {
		if delay >= jobDelayCap {
			break
		}
		delay = min(2*delay, jobDelayCap)
	}
	return delay
}

// settle records a failed execution on its job with a fresh grant, so the CP
// holds the job back before the next try. ctx is the execution's own, which
// ends with the session and when the poll loop withdraws the job.
func (w *Worker) settle(ctx context.Context, e *Execution, failure error) outcome {
	if failure == nil {
		return outcome{}
	}
	if ctx.Err() != nil {
		return outcome{err: context.Canceled}
	}
	e.mu.Lock()
	lost, request := e.lost, e.request()
	e.mu.Unlock()
	switch status.Code(lost) {
	case codes.Unavailable, codes.Unauthenticated:
		// The CP went away or no longer knows this Worker: the camera did
		// nothing wrong.
		return outcome{err: lost}
	}
	job, err := w.reportFailure(ctx, e, request, provision.Code(failure))
	id := cameraID(request.GetRef().GetId())
	switch status.Code(err) {
	case codes.OK:
	case codes.FailedPrecondition, codes.Aborted, codes.NotFound:
		w.cfg.Log.Info("camera job execution ended: its lease, assignment or job was settled or replaced", "job", id)
		return outcome{kind: jobReleased}
	default:
		return outcome{err: err}
	}
	// The job, the code and the count only: a driver's error may hold an
	// address, a credential or a device's answer.
	r := job.GetRetry()
	if r.GetParked() {
		w.cfg.Log.Warn("camera job failed too often and is parked; resume or cancel it", "job", id, "code", r.GetCode(), "failures", r.GetFailures())
	} else {
		w.cfg.Log.Warn("camera job failed; trying again later", "job", id, "code", r.GetCode(), "failures", r.GetFailures(), "next", r.GetDateNext().AsTime().Sub(r.GetDateFailed().AsTime()).String())
	}
	return outcome{kind: jobDeferred}
}

func (w *Worker) reportFailure(ctx context.Context, e *Execution, request *api.CameraWorkerCheckJobRequest, code string) (*api.CameraJob, error) {
	ctx, done := context.WithTimeout(ctx, 10*time.Second)
	defer done()
	// A checkpoint whose answer was lost may have moved the row.
	work, err := e.workers.CheckJob(ctx, request)
	if err != nil {
		return nil, err
	}
	j := work.GetJob()
	observed := &api.CameraJobObservation{}
	if v := j.GetObserved(); v != nil {
		observed = proto.Clone(v).(*api.CameraJobObservation)
	}
	observed.SetCode(code)
	stage := j.GetStage()
	if stage == api.CameraJobStage_CAMERA_JOB_STAGE_CLAIMED {
		stage = api.CameraJobStage_CAMERA_JOB_STAGE_WAITING
	}
	return e.jobs.Report(ctx, api.CameraJobReportRequest_builder{
		Ref: request.GetRef(), ExpectedVersion: j.GetDateUpdated(), OperationKey: operationKey(),
		LeaseGeneration: j.GetLeaseGeneration(), AssignmentGeneration: j.GetAssignmentGeneration(),
		Stage: stage, Observed: observed, RetryAfterMs: new(jobDelay(w.cfg.RetryInterval, j.GetRetry().GetFailures()).Milliseconds()),
	}.Build())
}
