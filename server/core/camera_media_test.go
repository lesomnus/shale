package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// mediaFixture is one managed camera whose published capture is running,
// without the Producer that runs it or the Worker that configured it.
type mediaFixture struct {
	*starvationFixture
	network    *api.CameraNetwork
	assignment *api.CameraAssignment
	device     *api.CameraDevice
	camera     *api.Source
	bound      *api.CameraBinding
	worker     *api.CameraWorker
}

func newMediaFixture(t *testing.T) *mediaFixture {
	t.Helper()
	x := &mediaFixture{starvationFixture: newStarvationFixture(t, &api.SetAddRequest_builder{}, api.LivePolicy_LIVE_POLICY_ON_DEMAND)}
	x.core.d.Dev = true
	ctx := t.Context()
	tenant := api.TenantRef_builder{Id: x.tenant.GetId()}.Build()
	var err error
	x.worker, err = x.sink.CameraWorker().Add(ctx, api.CameraWorkerAddRequest_builder{Tenant: tenant, Alias: "yard-worker", HardwareId: "yard-worker", State: api.HostState_HOST_STATE_ADOPTED, CertSerial: "1", DateCertExpired: timestamppb.New(x.now.Add(100000 * time.Hour))}.Build())
	require.NoError(t, err)
	x.network, err = x.sink.CameraNetwork().Add(ctx, api.CameraNetworkAddRequest_builder{Tenant: tenant, Alias: "yard-lan", Cidrs: []string{"192.0.2.0/24"}, Revision: 1}.Build())
	require.NoError(t, err)
	x.assignment, err = x.sink.CameraAssignment().Add(ctx, api.CameraAssignmentAddRequest_builder{Tenant: tenant, Network: api.CameraNetworkRef_builder{Id: x.network.GetId()}.Build(), Set: api.SetRef_builder{Id: x.set.GetId()}.Build(), Producer: api.ProducerRef_builder{Id: x.producer.GetId()}.Build(), WorkerSlot: "yard", WorkerId: x.worker.GetId(), Generation: 1, CatalogRevision: 7}.Build())
	require.NoError(t, err)
	x.device, err = x.sink.CameraDevice().Add(ctx, api.CameraDeviceAddRequest_builder{Tenant: tenant, Network: api.CameraNetworkRef_builder{Id: x.network.GetId()}.Build(), DeviceKey: "door", Endpoints: []*api.CameraObservedEndpoint{api.CameraObservedEndpoint_builder{Uri: "http://192.0.2.10/onvif/device_service"}.Build()}}.Build())
	require.NoError(t, err)
	x.camera = x.source("door", 1, 4_000_000)
	x.bound, err = x.sink.CameraBinding().Add(ctx, api.CameraBindingAddRequest_builder{Tenant: tenant, Assignment: api.CameraAssignmentRef_builder{Id: x.assignment.GetId()}.Build(), Device: api.CameraDeviceRef_builder{Id: x.device.GetId()}.Build(), Source: api.SourceRef_builder{Id: x.camera.GetId()}.Build(), LogicalKey: "door", SourceAlias: "door", Collect: true}.Build())
	require.NoError(t, err)
	x.publish(7, strings.Repeat("a", 32), 1)
	return x
}

func (x *mediaFixture) profile() *api.CameraCaptureProfile {
	return api.CameraCaptureProfile_builder{Codec: "h264", Width: 1920, Height: 1080, Fps: 25, MaxBitrateBps: 2_000_000, KeyframeIntervalMs: 2000}.Build()
}

// publish makes revision the published one, and epoch the capture of it that
// is starting.
func (x *mediaFixture) publish(revision int64, epoch string, sequence int64) {
	x.t.Helper()
	target := api.CameraApplyTarget_builder{AssignmentId: x.assignment.GetId(), BindingId: x.bound.GetId(), SourceId: x.camera.GetId(), AssignmentGeneration: 1, CatalogRevision: revision, SpecRevision: revision}.Build()
	if revision > x.assignment.GetCatalogRevision() {
		a, err := x.sink.CameraAssignment().Patch(x.t.Context(), api.CameraAssignmentPatchRequest_builder{Ref: api.CameraAssignmentRef_builder{Id: x.assignment.GetId()}.Build(), CatalogRevision: z.Ptr(revision), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(x.t, err)
		x.assignment = a
	}
	x.patch(api.CameraBindingPatchRequest_builder{
		Desired:             api.CameraCaptureSpec_builder{BindingId: x.bound.GetId(), SourceId: x.camera.GetId(), Alias: "door", Revision: revision, Input: "rtsp://192.0.2.10/stream1", Profile: x.profile()}.Build(),
		StartingApplication: api.CameraApplication_builder{Target: target, Sequence: sequence, CaptureEpoch: epoch, IntentKey: epoch, ProducerId: x.producer.GetId(), DateStarted: timestamppb.New(x.now)}.Build(),
	})
	x.now = x.now.Add(time.Minute)
}

func (x *mediaFixture) patch(b api.CameraBindingPatchRequest_builder) {
	x.t.Helper()
	b.Ref = api.CameraBindingRef_builder{Id: x.bound.GetId()}.Build()
	b.DateUpdatedForce = z.Ptr(true)
	_, err := x.sink.CameraBinding().Patch(x.t.Context(), b.Build())
	require.NoError(x.t, err)
	x.binding()
}

func (x *mediaFixture) binding() *api.CameraBinding {
	x.t.Helper()
	v, err := x.sink.CameraBinding().Get(x.t.Context(), api.CameraBindingGetRequest_builder{Ref: api.CameraBindingRef_builder{Id: x.bound.GetId()}.Build()}.Build())
	require.NoError(x.t, err)
	x.bound = v
	return v
}

func (x *mediaFixture) as(id []byte, row proto.Message) context.Context {
	f := frame.New(mustId(id), mustId(x.tenant.GetId()), frame.Whole())
	f.Row = row
	return frame.Into(x.t.Context(), f.WithScope(frame.Only(mustId(x.tenant.GetId()))))
}

func (x *mediaFixture) asProducer() context.Context { return x.as(x.producer.GetId(), x.producer) }
func (x *mediaFixture) asOperator() context.Context {
	return x.as(pdid.New(DomHolder).Bytes(), nil)
}

// measured is a complete window the camera's media was measured over just now.
func (x *mediaFixture) measured(edit ...func(*api.CameraCaptureProfile)) *api.CameraRuntimeMedia {
	p := x.profile()
	p.SetMaxBitrateBps(1_500_000)
	for _, f := range edit {
		f(p)
	}
	return api.CameraRuntimeMedia_builder{Profile: p, DateFirstMedia: timestamppb.New(x.now.Add(-6 * time.Second)), DateLastMedia: timestamppb.New(x.now.Add(-time.Second)), Frames: 125, Keyframes: 3}.Build()
}

func fps(v float64) func(*api.CameraCaptureProfile) {
	return func(p *api.CameraCaptureProfile) { p.SetFps(v) }
}

func (x *mediaFixture) request(state string, m *api.CameraRuntimeMedia) *api.CameraReportMediaRequest {
	app := x.binding().GetStartingApplication()
	return api.CameraReportMediaRequest_builder{Target: app.GetTarget(), Sequence: app.GetSequence(), CaptureEpoch: app.GetCaptureEpoch(), State: state, Measured: m}.Build()
}

func (x *mediaFixture) report(state string, m *api.CameraRuntimeMedia) *api.CameraMediaHealth {
	x.t.Helper()
	out, err := x.core.CameraAssignment().ReportMedia(x.asProducer(), x.request(state, m))
	require.NoError(x.t, err)
	if stored := x.binding().GetMedia(); stored != nil {
		require.True(x.t, proto.Equal(stored, out))
	}
	return out
}

func TestCameraMediaHealthIsOneEpisode(t *testing.T) {
	x := newMediaFixture(t)
	x.report("conforming", x.measured())
	require.Nil(t, x.binding().GetMedia(), "nothing was wrong, and nothing is kept of it")

	began := x.now
	first := x.report("mismatch", x.measured(fps(19.9)))
	require.Equal(t, []string{"fps"}, first.GetFields())
	require.InDelta(t, 25, first.GetExpected().GetFps(), 0)
	require.InDelta(t, 19.9, first.GetMeasured().GetProfile().GetFps(), 0)
	require.Equal(t, int64(7), first.GetSpecRevision())

	x.now = x.now.Add(5 * time.Minute)
	again := x.report("mismatch", x.measured(fps(19.4), func(p *api.CameraCaptureProfile) { p.SetKeyframeIntervalMs(2577) }))
	require.Equal(t, []string{"fps", "keyframe_interval"}, again.GetFields(), "the GOP takes longer at a lower cadence")
	require.True(t, again.GetDateBegan().AsTime().Equal(began), "the same episode")
	require.True(t, again.GetDateObserved().AsTime().Equal(x.now))

	x.now = x.now.Add(5 * time.Minute)
	other := x.report("mismatch", x.measured(fps(30)))
	require.True(t, other.GetDateBegan().AsTime().Equal(x.now), "faster than the profile is not the same trouble as slower")

	x.now = x.now.Add(5 * time.Minute)
	ended := x.report("conforming", x.measured())
	require.Equal(t, "conforming", ended.GetState())
	require.Empty(t, ended.GetFields())
	require.InDelta(t, 25, ended.GetMeasured().GetProfile().GetFps(), 0, "what is measured now")
	require.True(t, ended.GetDateBegan().AsTime().Equal(x.now))
	require.Nil(t, ended.GetDateEnded())
	was := ended.GetEnded()
	require.Equal(t, "mismatch", was.GetState())
	require.Equal(t, []string{"fps"}, was.GetFields())
	require.InDelta(t, 30, was.GetMeasured().GetProfile().GetFps(), 0, "the episode is kept as it was")
	require.True(t, was.GetDateBegan().AsTime().Equal(other.GetDateBegan().AsTime()))
	require.True(t, was.GetDateEnded().AsTime().Equal(x.now))
	version := x.bound.GetDateUpdated()
	x.report("conforming", x.measured())
	require.True(t, proto.Equal(version, x.binding().GetDateUpdated()), "said again, it writes nothing")

	x.report("unproven", nil)
	require.Empty(t, x.binding().GetMedia().GetFields())
	require.Nil(t, x.binding().GetMedia().GetDateEnded())
	require.Nil(t, x.binding().GetMedia().GetEnded())
}

// What was stored before the ended episode was kept apart says "conforming"
// beside the numbers of its trouble. The next report of it puts that right.
func TestCameraMediaHealthDropsAMixedRecovery(t *testing.T) {
	x := newMediaFixture(t)
	mixed := x.report("mismatch", x.measured(fps(19.9)))
	mixed.SetState("conforming")
	mixed.SetDateEnded(timestamppb.New(x.now))
	x.patch(api.CameraBindingPatchRequest_builder{Media: mixed})
	now := x.report("conforming", x.measured())
	require.Empty(t, now.GetFields())
	require.InDelta(t, 25, now.GetMeasured().GetProfile().GetFps(), 0)
	require.Nil(t, now.GetDateEnded())
	require.Nil(t, now.GetEnded())
	require.Len(t, now.GetReconcile().GetRecent(), len(mixed.GetReconcile().GetRecent()))
}

func TestCameraAppliedInTheDark(t *testing.T) {
	x := newMediaFixture(t)
	app := x.bound.GetStartingApplication()
	ref := api.CameraCredentialReference_builder{Provider: "fixture", Id: "streaming", Version: "1", Purpose: "streaming"}.Build()
	desired := proto.Clone(x.bound.GetDesired()).(*api.CameraCaptureSpec)
	desired.SetCredential(ref)
	x.patch(api.CameraBindingPatchRequest_builder{Desired: desired})
	apply := func(edit ...func(*api.CameraCaptureProfile)) error {
		_, err := x.core.CameraAssignment().Applied(x.asProducer(), api.CameraAppliedRequest_builder{Target: app.GetTarget(), Sequence: app.GetSequence(), CaptureEpoch: app.GetCaptureEpoch(), Media: x.measured(edit...), UsedCredential: ref}.Build())
		return err
	}
	slower := func(p *api.CameraCaptureProfile) { p.SetFps(16.6); p.SetKeyframeIntervalMs(3012) }
	require.Equal(t, codes.FailedPrecondition, status.Code(apply(fps(30))))
	require.Equal(t, codes.FailedPrecondition, status.Code(apply(slower, func(p *api.CameraCaptureProfile) { p.SetWidth(1280) })))
	require.NoError(t, apply(slower))
	require.InDelta(t, 16.6, x.binding().GetAppliedApplication().GetMedia().GetProfile().GetFps(), 0)
	require.Equal(t, "mismatch", x.report("mismatch", x.measured(slower)).GetState(), "and its health still says it")
}

func TestCameraMediaHealthFences(t *testing.T) {
	x := newMediaFixture(t)
	slow := x.measured(fps(19.9))
	for name, tc := range map[string]struct {
		code codes.Code
		edit func(*api.CameraReportMediaRequest)
	}{
		"another epoch":       {codes.Aborted, func(r *api.CameraReportMediaRequest) { r.SetCaptureEpoch(strings.Repeat("b", 32)) }},
		"another sequence":    {codes.Aborted, func(r *api.CameraReportMediaRequest) { r.SetSequence(2) }},
		"another generation":  {codes.Aborted, func(r *api.CameraReportMediaRequest) { r.GetTarget().SetAssignmentGeneration(2) }},
		"another revision":    {codes.Aborted, func(r *api.CameraReportMediaRequest) { r.GetTarget().SetSpecRevision(6) }},
		"conforming media":    {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.SetMeasured(x.measured()) }},
		"mismatch as healthy": {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.SetState("conforming") }},
		"unproven and shown":  {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.SetState("unproven") }},
		"no keyframe":         {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.GetMeasured().SetKeyframes(0) }},
		"unknown state":       {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.SetState("fine") }},
		"stale evidence": {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) {
			r.GetMeasured().SetDateFirstMedia(timestamppb.New(x.now.Add(-time.Hour)))
		}},
		"nothing was measured": {codes.InvalidArgument, func(r *api.CameraReportMediaRequest) { r.ClearMeasured() }},
	} {
		t.Run(name, func(t *testing.T) {
			r := proto.Clone(x.request("mismatch", slow)).(*api.CameraReportMediaRequest)
			tc.edit(r)
			_, err := x.core.CameraAssignment().ReportMedia(x.asProducer(), r)
			require.Equal(t, tc.code, status.Code(err), err)
			require.Nil(t, x.binding().GetMedia())
		})
	}
	_, err := x.core.CameraAssignment().ReportMedia(x.asOperator(), x.request("mismatch", slow))
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
