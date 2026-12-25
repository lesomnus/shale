package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
)

// commits is the node's event for a candidate's file, applied.
func (f *capFixture) commits(al *api.Allocation, i int, started time.Time, size int64, incomplete bool) {
	f.t.Helper()
	c := al.GetCandidates()[i]
	resp, err := f.core.Node().PushEvents(as(mustId(c.GetNodeId())), api.NodePushEventsRequest_builder{Events: []*api.Event{
		api.Event_builder{Stored: api.LaminaStored_builder{
			LaminaId: al.GetLaminaId(), AttemptId: c.GetAttemptId(), SinkId: c.GetSinkId(), LaminaKey: c.GetLaminaKey(),
			Size: size, Incomplete: incomplete, DateStarted: timestamppb.New(started),
		}.Build()}.Build(),
	}}.Build())
	require.NoError(f.t, err)
	require.Equal(f.t, int32(1), resp.GetApplied())
}

func (f *capFixture) reallocate(al *api.Allocation) (*api.Allocation, error) {
	return f.core.Lamina().Reallocate(f.ctx, api.LaminaReallocateRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
}

func (f *capFixture) row(al *api.Allocation) *api.Lamina {
	f.t.Helper()
	v, err := f.sink.Lamina().Get(f.t.Context(), api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
	require.NoError(f.t, err)

	return v
}

func (f *capFixture) attemptState(id []byte) api.AttemptState {
	f.t.Helper()
	v, err := f.sink.Attempt().Get(f.t.Context(), api.AttemptGetRequest_builder{Ref: api.AttemptRef_builder{Id: id}.Build()}.Build())
	require.NoError(f.t, err)

	return v.GetState()
}

func (f *capFixture) tenantBytes() int64 {
	f.t.Helper()
	v, err := f.sink.Tenant().Get(f.t.Context(), api.TenantGetRequest_builder{Ref: f.tenant}.Build())
	require.NoError(f.t, err)

	return v.GetStoredBytes()
}

// A producer cut off past abandon_timeout still holds the whole segment, and
// uploads it elsewhere in place of the truncated one the node finalized
// (§15, §14), whichever way it asks. The complete lamina is then replaced by
// nothing, and the truncated file is a duplicate GC reclaims.
func TestTruncatedLaminaIsReplaced(t *testing.T) {
	for name, ask := range map[string]func(f *capFixture, al *api.Allocation, at time.Time) (*api.Allocation, error){
		"Reallocate": func(f *capFixture, al *api.Allocation, _ time.Time) (*api.Allocation, error) { return f.reallocate(al) },
		"Allocate": func(f *capFixture, _ *api.Allocation, at time.Time) (*api.Allocation, error) {
			return f.allocateOne(f.srcs[0], at)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCapFixture(t)
			at := f.slot(f.srcs[0]).Add(time.Second)
			al, err := f.allocateOne(f.srcs[0], at)
			require.NoError(t, err)
			f.commits(al, 0, at, 4096, true)
			require.Equal(t, int64(4096), f.tenantBytes())

			// Its dates moved meanwhile: the file that replaces it has them.
			kept := f.now.Add(90 * 24 * time.Hour)
			_, err = f.sink.Lamina().Patch(t.Context(), api.LaminaPatchRequest_builder{
				Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), DateExpired: timestamppb.New(kept), DateDeleted: timestamppb.New(kept), DateUpdated: f.row(al).GetDateUpdated(),
			}.Build())
			require.NoError(t, err)

			again, err := ask(f, al, at)
			require.NoError(t, err)
			require.Equal(t, al.GetLaminaId(), again.GetLaminaId())
			require.NotEmpty(t, again.GetCandidates(), "somewhere to send the complete segment")
			cand := again.GetCandidates()[0]
			require.NotEqual(t, al.GetCandidates()[0].GetLaminaKey(), cand.GetLaminaKey(), "not at the key that is taken")
			claims, err := token.Parse(cand.GetToken())
			require.NoError(t, err)
			require.Equal(t, kept.UnixMilli(), claims.GetRecord().GetDateExpiredMs())
			require.Equal(t, kept.UnixMilli(), claims.GetRecord().GetDateDeletedMs())
			require.True(t, f.row(al).GetIncomplete(), "until then the truncated one stays readable")

			renewed, err := f.core.Lamina().Renew(f.ctx, api.LaminaRenewRequest_builder{
				Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: cand.GetAttemptId()}.Build(),
			}.Build())
			require.NoError(t, err)
			require.NotEmpty(t, renewed.GetCandidates())

			f.commits(again, 0, at, 1<<20, false)
			row := f.row(al)
			require.False(t, row.GetIncomplete())
			require.Equal(t, cand.GetLaminaKey(), row.GetLaminaKey())
			require.Equal(t, int64(1<<20), f.tenantBytes(), "the truncated file counts no more")
			require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attemptState(al.GetCandidates()[0].GetAttemptId()))

			// Complete, nothing replaces it.
			_, err = f.reallocate(al)
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
			none, err := f.allocateOne(f.srcs[0], at)
			require.NoError(t, err)
			require.Equal(t, al.GetLaminaId(), none.GetLaminaId())
			require.Empty(t, none.GetCandidates())
			f.commits(al, 1, at, 9, false)
			require.Equal(t, cand.GetLaminaKey(), f.row(al).GetLaminaKey())

			// The truncated file goes once its own dates pass, alone.
			old := al.GetCandidates()[0]
			gc, err := f.core.Sink().ProposeGc(as(mustId(old.GetNodeId())), api.SinkProposeGcRequest_builder{
				Ref: api.SinkRef_builder{Id: old.GetSinkId()}.Build(), Reason: api.GcReason_GC_REASON_SWEEP, BytesNeeded: 4096,
				Candidates: []*api.GcCandidate{api.GcCandidate_builder{LaminaKey: old.GetLaminaKey(), Size: 4096, DateDeleted: timestamppb.New(f.now.Add(-time.Minute))}.Build()},
			}.Build())
			require.NoError(t, err)
			require.True(t, gc.GetDecisions()[0].GetApproved())
			require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.row(al).GetState())
			require.Equal(t, int64(1<<20), f.tenantBytes())
		})
	}
}

// With every sink given an attempt, the one that has the truncated file
// takes the whole one too, at another key: a deployment of one sink has no
// other. One that refused the segment is not asked again.
func TestTruncatedLaminaReplacedOnItsOwnSink(t *testing.T) {
	f := newCapFixture(t)
	at := f.slot(f.srcs[0]).Add(time.Second)
	al, err := f.allocateOne(f.srcs[0], at)
	require.NoError(t, err)
	require.Len(t, al.GetCandidates(), 3)
	for _, c := range al.GetCandidates()[1:] {
		_, err := f.core.Lamina().ReportAttempt(f.ctx, api.LaminaReportAttemptRequest_builder{
			Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: c.GetAttemptId()}.Build(), FailureReason: "refused: 403",
		}.Build())
		require.NoError(t, err)
	}
	_, err = f.reallocate(al)
	require.Equal(t, codes.Unavailable, status.Code(err), "every sink tried, and nothing stored: %v", err)
	f.commits(al, 0, at, 4096, true)
	again, err := f.reallocate(al)
	require.NoError(t, err)
	require.Len(t, again.GetCandidates(), 1)
	require.Equal(t, al.GetCandidates()[0].GetSinkId(), again.GetCandidates()[0].GetSinkId())
	require.NotEqual(t, al.GetCandidates()[0].GetLaminaKey(), again.GetCandidates()[0].GetLaminaKey())
}

// Only the segment a node truncated takes its place. What a producer that
// restarted records next in the slot is another one, however soon it begins,
// and the look-ahead, which knows of no segment, is offered nothing.
func TestTruncatedLaminaIsNotTheNextSegments(t *testing.T) {
	f := newCapFixture(t)
	src := f.srcs[0]
	at := f.slot(src)
	al, err := f.allocateOne(src, at)
	require.NoError(t, err)
	f.commits(al, 0, at, 4096, true)

	ahead, err := f.core.Set().Allocate(f.ctx, api.SetAllocateRequest_builder{Ref: api.SetRef_builder{Id: f.set.GetId()}.Build()}.Build())
	require.NoError(t, err)
	seen := false
	for _, v := range ahead.GetAllocations() {
		if string(v.GetLaminaId()) == string(al.GetLaminaId()) {
			seen = true
			require.Empty(t, v.GetCandidates())
		}
	}
	require.True(t, seen)

	next, err := f.allocateOne(src, at.Add(time.Second))
	require.NoError(t, err)
	require.NotEqual(t, pdid.Id(mustId(al.GetLaminaId())), pdid.Id(mustId(next.GetLaminaId())))
	require.NotEmpty(t, next.GetCandidates())
}
