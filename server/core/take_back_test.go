package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
)

// handing is a producer that records capFixture's set through a satellite.
type handing struct {
	*capFixture
	sat, producer pdid.Id
}

func newHanding(f *capFixture) *handing {
	f.t.Helper()
	h := &handing{capFixture: f, sat: pdid.New(DomSatellite), producer: pdid.New(DomProducer)}
	_, err := f.sink.Satellite().Add(f.t.Context(), api.SatelliteAddRequest_builder{
		Id: h.sat.Bytes(), Alias: "ours", HardwareId: "ours", State: api.HostState_HOST_STATE_ADOPTED, DateSeen: timestamppb.New(f.now),
	}.Build())
	require.NoError(f.t, err)
	_, err = f.sink.Producer().Add(f.t.Context(), api.ProducerAddRequest_builder{
		Id: h.producer.Bytes(), Tenant: f.tenant, Alias: "pi", HardwareId: "pi", State: api.HostState_HOST_STATE_ADOPTED,
		Set: api.SetRef_builder{Id: f.set.GetId()}.Build(), Satellite: api.SatelliteRef_builder{Id: h.sat.Bytes()}.Build(),
	}.Build())
	require.NoError(f.t, err)
	f.ctx = frame.Into(f.t.Context(), frame.New(h.producer, mustId(f.tenant.GetId()), frame.Whole()))

	return h
}

// offered is a lamina the producer was given and the satellite is recorded
// as the holder of.
func (h *handing) offered(at time.Time) *api.Allocation {
	h.t.Helper()
	al, err := h.asks(h.srcs[0], at, time.Hour, nil)
	require.NoError(h.t, err)
	require.NoError(h.t, h.accept(al))

	return al
}

func (h *handing) accept(al *api.Allocation) error {
	_, err := h.core.Satellite().Accept(as(h.sat), api.SatelliteAcceptRequest_builder{LaminaId: al.GetLaminaId()}.Build())
	return err
}

func (h *handing) takeBack(by pdid.Id, al *api.Allocation) (*api.Allocation, error) {
	ctx := frame.Into(h.t.Context(), frame.New(by, mustId(h.tenant.GetId()), frame.Whole()))
	return h.core.Lamina().Renew(ctx, api.LaminaRenewRequest_builder{
		Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: al.GetCandidates()[0].GetAttemptId()}.Build(), TakeBack: true,
	}.Build())
}

func (h *handing) row(al *api.Allocation) *api.Lamina {
	h.t.Helper()
	v, err := h.sink.Lamina().Get(h.t.Context(), api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
	require.NoError(h.t, err)

	return v
}

func (h *handing) restarts() {
	h.core.satelliteRestarted(h.t.Context(), h.sat, api.SatelliteStatus_builder{Incarnation: "one"}.Build(), api.SatelliteStatus_builder{Incarnation: "two"}.Build())
}

func (h *handing) givesUp(al *api.Allocation) error {
	_, err := h.core.Lamina().ReportFailure(as(h.sat), api.LaminaReportFailureRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Reason: "x"}.Build())
	return err
}

// A satellite recorded as a lamina's holder that died before the producer
// heard so holds nothing of it, and it cannot say so any more. The producer,
// which uploads it itself, does (§41.9, #431): the lamina is not the
// satellite's to lose, whether that is said before the control plane finds
// the satellite restarted or after.
func TestTakenBackLaminaIsNotTheSatellitesToLose(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		h := newHanding(f)
		ours := func(al *api.Allocation) {
			t.Helper()
			v := h.row(al)
			require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, v.GetState())
			require.Empty(t, v.GetSatellite().GetId())
			require.Equal(t, codes.FailedPrecondition, status.Code(h.accept(al)), "an Accept that comes late")
			next, err := h.asks(h.srcs[0], al.GetDateStarted().AsTime(), time.Hour, al.GetLaminaId())
			require.NoError(t, err)
			require.Equal(t, al.GetLaminaId(), next.GetLaminaId())
			require.Len(t, next.GetCandidates(), Candidates)
			require.Equal(t, al.GetCandidates()[0].GetLaminaKey(), next.GetCandidates()[0].GetLaminaKey(), "the attempts it uploads with")
		}
		started := func() time.Time {
			f.now = f.now.Add(capSegment)
			return f.slot(f.srcs[0])
		}

		// Before: nothing is lost with the satellite.
		al := h.offered(started())
		next, err := h.takeBack(h.producer, al)
		require.NoError(t, err)
		require.Equal(t, al.GetCandidates()[0].GetAttemptId(), next.GetCandidates()[0].GetAttemptId())
		h.restarts()
		ours(al)
		_, err = h.takeBack(h.producer, al)
		require.NoError(t, err, "said twice")
		ours(al)

		// After, and after the satellite gave it up itself.
		for name, lose := range map[string]func(*api.Allocation){
			"restarted": func(*api.Allocation) { h.restarts() },
			"gave up":   func(al *api.Allocation) { require.NoError(t, h.givesUp(al)) },
		} {
			al := h.offered(started())
			lose(al)
			require.Equal(t, api.LaminaState_LAMINA_STATE_LOST, h.row(al).GetState(), name)
			_, err = h.takeBack(h.producer, al)
			require.NoError(t, err, name)
			ours(al)
		}
	})
}

// Only the producer of the lamina takes it back, and what the producer gave
// up itself, or a node has, stays so.
func TestTakeBackIsTheProducers(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		h := newHanding(f)
		f.now = f.slot(f.srcs[0]).Add(capSegment)
		al := h.offered(f.slot(f.srcs[0]))
		for _, by := range []pdid.Id{h.sat, pdid.New(DomProducer), pdid.New(DomHolder)} {
			_, err := h.takeBack(by, al)
			require.Error(t, err)
			require.Equal(t, h.sat.Bytes(), h.row(al).GetSatellite().GetId())
		}
		f.commits(al, 0, al.GetDateStarted().AsTime(), 1000, false)
		_, err := h.takeBack(h.producer, al)
		require.Error(t, err)
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, h.row(al).GetState())

		f.now = f.now.Add(capSegment)
		al, err = h.asks(f.srcs[0], f.slot(f.srcs[0]), time.Hour, nil)
		require.NoError(t, err)
		_, err = h.core.Lamina().ReportFailure(f.ctx, api.LaminaReportFailureRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Reason: "x"}.Build())
		require.NoError(t, err)
		_, err = h.takeBack(h.producer, al)
		require.Error(t, err)
		require.Equal(t, api.LaminaState_LAMINA_STATE_LOST, h.row(al).GetState())
	})
}

// A satellite that holds a segment whose producer never heard so, and uploads
// it itself, is told at its next heartbeat, and may do nothing more about it
// (§41.9, #431): the two would send one segment to one key.
func TestSatelliteIsToldWhatWasTakenBack(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		h := newHanding(f)
		f.now = f.slot(f.srcs[0]).Add(capSegment)
		taken := h.offered(f.slot(f.srcs[0]))
		f.now = f.now.Add(capSegment)
		kept := h.offered(f.slot(f.srcs[0]))
		beat := func() [][]byte {
			t.Helper()
			resp, err := f.core.Satellite().Heartbeat(as(h.sat), api.SatelliteHeartbeatRequest_builder{
				Status: api.SatelliteStatus_builder{Incarnation: "one", Held: [][]byte{kept.GetLaminaId(), taken.GetLaminaId()}}.Build(),
			}.Build())
			require.NoError(t, err)
			return resp.GetTakenBack()
		}
		require.Empty(t, beat())
		_, err := h.takeBack(h.producer, taken)
		require.NoError(t, err)
		require.Equal(t, [][]byte{taken.GetLaminaId()}, beat())

		sat, ref := as(h.sat), api.LaminaRef_builder{Id: taken.GetLaminaId()}.Build()
		at := api.AttemptRef_builder{Id: taken.GetCandidates()[0].GetAttemptId()}.Build()
		for name, call := range map[string]func() error{
			"Renew": func() error {
				_, err := f.core.Lamina().Renew(sat, api.LaminaRenewRequest_builder{Ref: ref, Attempt: at}.Build())
				return err
			},
			"ReportAttempt": func() error {
				_, err := f.core.Lamina().ReportAttempt(sat, api.LaminaReportAttemptRequest_builder{Ref: ref, Attempt: at, FailureReason: "x"}.Build())
				return err
			},
			"Reallocate": func() error {
				_, err := f.core.Lamina().Reallocate(sat, api.LaminaReallocateRequest_builder{Ref: ref}.Build())
				return err
			},
			"ReportFailure": func() error { return h.givesUp(taken) },
		} {
			require.Equal(t, codes.FailedPrecondition, status.Code(call()), name)
		}
		require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, h.row(taken).GetState())
		require.NoError(t, h.givesUp(kept))
	})
}

// A satellite that finds an earlier process's bytes in the way of a segment
// it holds is allocated a lamina of its own for it, the one the producer would
// have been, in the producer's name, and is recorded as its holder (§12.5,
// §41.9, #431). It asks after a lamina it holds, of a producer it serves, and
// for nothing else.
func TestSatelliteAllocatesForItsProducer(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		h := newHanding(f)
		f.now = f.slot(f.srcs[0]).Add(capSegment)
		first := f.slot(f.srcs[0])
		al := h.offered(first)
		f.now = f.now.Add(2 * time.Second)
		started := f.now
		ask := func(by pdid.Id, edit func(*api.LaminaAllocateRequest)) (*api.Allocation, error) {
			req := api.LaminaAllocateRequest_builder{
				Source: api.SourceRef_builder{Id: f.srcs[0].GetId()}.Build(), DateStarted: timestamppb.New(started),
				After: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), UptimeMs: 100,
			}.Build()
			if edit != nil {
				edit(req)
			}
			v, err := f.core.Lamina().Allocate(as(by), req)
			f.made()
			return v, err
		}
		for name, c := range map[string]struct {
			by   pdid.Id
			edit func(*api.LaminaAllocateRequest)
		}{
			"another satellite": {pdid.New(DomSatellite), nil},
			"after nothing":     {h.sat, func(r *api.LaminaAllocateRequest) { r.ClearAfter() }},
		} {
			_, err := ask(c.by, c.edit)
			require.Equal(t, codes.PermissionDenied, status.Code(err), "%s: %v", name, err)
		}
		loose, err := h.asks(f.srcs[1], f.slot(f.srcs[1]), time.Hour, nil)
		require.NoError(t, err)
		_, err = ask(h.sat, func(r *api.LaminaAllocateRequest) { r.SetAfter(api.LaminaRef_builder{Id: loose.GetLaminaId()}.Build()) })
		require.Equal(t, codes.PermissionDenied, status.Code(err), "one it does not hold")

		own, err := ask(h.sat, func(r *api.LaminaAllocateRequest) {
			// Whatever it says, the segment is of the source it holds it for.
			r.SetSource(api.SourceRef_builder{Id: f.srcs[2].GetId()}.Build())
		})
		require.NoError(t, err)
		require.NotEqual(t, al.GetLaminaId(), own.GetLaminaId())
		require.Equal(t, f.srcs[0].GetId(), own.GetSourceId())
		v := h.row(own)
		require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, v.GetState())
		require.Equal(t, h.sat.Bytes(), v.GetSatellite().GetId())
		require.Equal(t, f.tenant.GetId(), v.GetTenant().GetId())
		require.Len(t, own.GetCandidates(), Candidates)
		for _, c := range own.GetCandidates() {
			claims, err := token.Parse(c.GetToken())
			require.NoError(t, err)
			require.Equal(t, h.producer.Bytes(), claims.GetActor(), "the producer's token")
			require.Equal(t, f.tenant.GetId(), claims.GetActorTenant())
		}
		again, err := ask(h.sat, nil)
		require.NoError(t, err, "its answer was lost")
		require.Equal(t, own.GetLaminaId(), again.GetLaminaId())
		// The producer is given no other.
		mine, err := f.core.Lamina().Allocate(f.ctx, api.LaminaAllocateRequest_builder{
			Source: api.SourceRef_builder{Id: f.srcs[0].GetId()}.Build(), DateStarted: timestamppb.New(started),
			After: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), UptimeMs: 100,
		}.Build())
		require.NoError(t, err)
		require.Equal(t, own.GetLaminaId(), mine.GetLaminaId())

		_, err = h.takeBack(h.producer, al)
		require.NoError(t, err)
		_, err = ask(h.sat, nil)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "its producer uploads it")
	})
}

// A satellite's report of foreign bytes says whose it was, and a sink where
// they were is still not one that failed: with no other, the segment had
// nowhere to go and was LOST (#431).
func TestForeignBytesReportedForAProducer(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		h := newHanding(f)
		f.now = f.slot(f.srcs[0]).Add(capSegment)
		al := h.offered(f.slot(f.srcs[0]))
		ref := api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()
		for _, c := range al.GetCandidates() {
			_, err := f.core.Lamina().ReportAttempt(as(h.sat), api.LaminaReportAttemptRequest_builder{
				Ref: ref, Attempt: api.AttemptRef_builder{Id: c.GetAttemptId()}.Build(), FailureReason: ForeignBytesReason,
			}.Build())
			require.NoError(t, err)
		}
		next, err := f.core.Lamina().Reallocate(as(h.sat), api.LaminaReallocateRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		require.Len(t, next.GetCandidates(), 1)
	})
}
