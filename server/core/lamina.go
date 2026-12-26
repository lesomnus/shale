package core

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
	"time"
	"uuid"

	"github.com/lesomnus/z"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/ent/predicate"
	"github.com/lesomnus/shale/internal/placement"
)

type coreLamina struct {
	Core
	api.LaminaServiceServer
}

func (s Core) Lamina() api.LaminaServiceServer {
	return coreLamina{s, s.Next().Lamina()}
}

// setOf reads a set through the wall by id.
func (s Core) setOf(ctx context.Context, id []byte) (*api.Set, error) {
	return s.Next().Set().Get(ctx, api.SetGetRequest_builder{
		Ref: api.SetRef_builder{Id: id}.Build(),
	}.Build())
}

// Allocate is one allocation for one segment of one source (§12.1).
func (s coreLamina) Allocate(ctx context.Context, req *api.LaminaAllocateRequest) (*api.Allocation, error) {
	defer func(began time.Time) {
		s.d.metrics().AllocLatency.Record(ctx, float64(time.Since(began).Microseconds())/1000)
	}(time.Now())
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	who, tenant, by := f.Actor, f.Tenant, ""
	if kindOf(f.Actor) == DomSatellite {
		// In the name of the producer whose segment it holds (§41.9), and for
		// that alone.
		var before *api.Lamina
		if before, who, tenant, by, err = s.heldBefore(ctx, f, req.GetAfter()); err != nil {
			return nil, err
		}
		req = api.LaminaAllocateRequest_builder{
			Source: api.SourceRef_builder{Id: before.GetSource().GetId()}.Build(), After: api.LaminaRef_builder{Id: before.GetId()}.Build(),
			DateStarted: req.GetDateStarted(), CaptureEpoch: before.GetCaptureEpoch(), UptimeMs: req.GetUptimeMs(),
		}.Build()
		if req.GetDateStarted() == nil {
			return nil, invalid("date_started", "the start of the segment the satellite holds")
		}
	}

	src, err := s.Next().Source().Get(ctx, api.SourceGetRequest_builder{
		Ref: req.GetSource(),
	}.Build())
	if err != nil {
		return nil, err
	}
	set, err := s.setOf(ctx, src.GetSet().GetId())
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) == DomProducer {
		if err := s.producerOwns(ctx, f.Actor, set); err != nil {
			return nil, err
		}
	}

	a, err := s.allocCtx(ctx, set)
	if err != nil {
		return nil, err
	}
	a.startedAt(req.GetUptimeMs())
	prof := segmentOf(src, set, a.bounds)
	if prof == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "source %s has no max_bitrate; negotiate first", src.GetAlias())
	}

	t := a.now
	if req.GetDateStarted() != nil {
		t = req.GetDateStarted().AsTime()
		a.resend = true
	}
	// The segment's own start decides which lamina of its slot it is
	// (§12.1, §15); the slot's start stands in when the producer gave none.
	if req.GetDateStarted() == nil {
		d := time.Duration(prof.GetDurationSeconds()) * time.Second
		t = slotOf(t, set.GetId(), int(src.GetOrdinal()), len(a.members), d)
	}
	after := pdid.Nil
	if len(req.GetAfter().GetId()) > 0 {
		id, err := pdid.From(req.GetAfter().GetId())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "after: %v", err)
		}
		after = id
	}
	if len(req.GetLamina().GetId()) > 0 {
		id, err := pdid.From(req.GetLamina().GetId())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "lamina: %v", err)
		}
		if id != after {
			a.lamina = id
		}
	}

	var out *api.Allocation
	managed, err := s.cameraHasBinding(ctx, src)
	if err != nil {
		return nil, err
	}
	transaction := s.tx
	if managed || by != "" {
		// A satellite's call is the producer's, authorized above (§41.9).
		transaction = s.ownTx
	}
	err = transaction(ctx, func(ctx context.Context, next api.Server) error {
		if by != "" {
			// The one it holds, before the attempts of any: its producer may
			// have taken it back since it was read.
			o, err := s.lockLamina(ctx, after.Uuid())
			if err != nil {
				return err
			}
			if o == nil || o.TakenBack || o.SatelliteId != f.Actor.Uuid() {
				return errTakenBack
			}
		}
		v, err := New(next, s.d).allocateSlot(ctx, next, a, src, t, after, who, tenant, req.GetCaptureEpoch(), false)
		if err != nil {
			return err
		}
		out = v
		if by == "" {
			return nil
		}

		return s.holdAs(ctx, next, f.Actor, v)
	})
	if err != nil {
		return nil, err
	}
	if by != "" {
		s.d.log().Info("allocated for a producer: the slot's lamina holds what it recorded before it restarted", "by", by, "after", after.String(), "lamina", mustId(out.GetLaminaId()).String())
	}

	return out, nil
}

// heldBefore is the lamina a satellite holds a segment for and is not to store
// it as, an earlier process of the producer having sent bytes for it (§12.5),
// and who the satellite asks for (onBehalf).
func (s Core) heldBefore(ctx context.Context, f *frame.Frame, ref *api.LaminaRef) (obj *api.Lamina, who, tenant pdid.Id, by string, err error) {
	if len(ref.GetId()) == 0 {
		return nil, pdid.Nil, pdid.Nil, "", status.Error(codes.PermissionDenied, "a satellite allocates only after a lamina it holds")
	}
	if obj, err = s.LaminaRow(ctx, ref); err != nil {
		return nil, pdid.Nil, pdid.Nil, "", err
	}
	if who, tenant, by, err = s.onBehalf(ctx, f, obj); err != nil {
		return nil, pdid.Nil, pdid.Nil, "", err
	}
	if string(obj.GetSatellite().GetId()) != string(f.Actor.Bytes()) {
		return nil, pdid.Nil, pdid.Nil, "", status.Error(codes.PermissionDenied, "this satellite does not hold the lamina")
	}

	return obj, who, tenant, by, nil
}

// holdAs records a satellite as the holder of the lamina it was just
// allocated, as Accept would.
func (s Core) holdAs(ctx context.Context, own api.Server, sat pdid.Id, al *api.Allocation) error {
	o, err := s.lockLamina(ctx, mustId(al.GetLaminaId()).Uuid())
	if err != nil {
		return err
	}
	if o == nil || o.State != int32(api.LaminaState_LAMINA_STATE_PENDING) || o.TakenBack || !isZero(o.SatelliteId) && o.SatelliteId != sat.Uuid() {
		return failed("the slot's lamina is not to be held")
	}
	_, err = own.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
		Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Satellite: api.SatelliteRef_builder{Id: sat.Bytes()}.Build(), DateUpdatedForce: z.Ptr(true),
	}.Build())

	return err
}

// LaminaRow reads a lamina through the wall.
func (s Core) LaminaRow(ctx context.Context, ref *api.LaminaRef) (*api.Lamina, error) {
	return s.Next().Lamina().Get(ctx, api.LaminaGetRequest_builder{
		Ref: ref,
	}.Build())
}

// onBehalf is who a call on a lamina is made for (§41.9): the caller, and
// its tenant; or, for a satellite, the producer it acts for, which must
// record the lamina's set and be assigned to it, and the lamina's tenant,
// so the tokens and rows are the producer's as they would have been. One the
// producer took back is no satellite's to act on. by
// names the satellite for the history the call leaves, empty otherwise.
func (s Core) onBehalf(ctx context.Context, f *frame.Frame, obj *api.Lamina) (who, tenant pdid.Id, by string, err error) {
	if kindOf(f.Actor) != DomSatellite {
		return f.Actor, f.Tenant, "", nil
	}
	who, err = s.satelliteActsFor(ctx, f.Actor, obj.GetSet().GetId())
	if err != nil {
		return pdid.Nil, pdid.Nil, "", err
	}
	o, err := s.ent(ctx).Lamina.Get(ctx, mustId(obj.GetId()).Uuid())
	if err != nil {
		return pdid.Nil, pdid.Nil, "", err
	}
	if o.TakenBack {
		return pdid.Nil, pdid.Nil, "", errTakenBack
	}

	return who, pdid.Id(o.TenantId), "satellite " + s.satelliteName(ctx, f.Actor), nil
}

// byWhom is a reason as history keeps it: a satellite's call says it is
// the satellite's, for the producer it acts for (§41.9).
func byWhom(by, reason string) string {
	if by == "" {
		return reason
	}

	return by + ", for its producer: " + reason
}

// Reallocate is the next candidate after the ones an allocation carried
// (§13): the ranking again, skipping every sink that already has an attempt.
// A lamina a node truncated is reallocated as a PENDING one is, for the
// segment's holder to store it whole (§15).
func (s coreLamina) Reallocate(ctx context.Context, req *api.LaminaReallocateRequest) (*api.Allocation, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	obj, err := s.LaminaRow(ctx, req.GetRef())
	if err != nil {
		return nil, err
	}
	who, tenant, by, err := s.onBehalf(ctx, f, obj)
	if err != nil {
		return nil, err
	}
	if !replaceable(obj.GetState(), obj.GetIncomplete()) {
		return nil, failed("lamina is %s, not pending", obj.GetState())
	}

	src, err := s.Next().Source().Get(ctx, api.SourceGetRequest_builder{
		Ref: api.SourceRef_builder{Id: obj.GetSource().GetId()}.Build(),
	}.Build())
	if err != nil {
		return nil, err
	}
	set, err := s.setOf(ctx, obj.GetSet().GetId())
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) == DomProducer {
		if err := s.producerOwns(ctx, f.Actor, set); err != nil {
			return nil, err
		}
	}

	frozen, managed, err := s.cameraAllocationPreflight(ctx, src, obj.GetCaptureEpoch(), obj.GetDateStarted().AsTime(), who, tenant)
	if err != nil {
		return nil, err
	}

	a, err := s.allocCtx(ctx, set)
	if err != nil {
		return nil, err
	}
	objId := mustId(obj.GetId())
	a.resend, a.lamina = true, objId
	tried, err := s.ent(ctx).Attempt.Query().Where(attempt.LaminaIdEQ(objId.Uuid())).All(ctx)
	if err != nil {
		return nil, err
	}
	used := map[pdid.Id]bool{}
	// spare are the sinks of a truncated lamina that refused nothing: the
	// one that has it, and those whose attempts its commit ended. A fresh
	// key there is as good, once no other sink is left.
	spare := map[pdid.Id]bool{}
	for _, t := range tried {
		// A sink where the producer found an earlier incarnation's bytes
		// at the key is not a sink that failed: a fresh attempt there has a
		// fresh key (§12.5).
		// A satellite's report says whose it was before the reason (byWhom).
		if t.State == int32(api.AttemptState_ATTEMPT_STATE_FAILED) && strings.HasSuffix(t.FailureReason, ForeignBytesReason) {
			continue
		}
		used[pdid.Id(t.SinkId)] = true
	}
	if obj.GetState() == api.LaminaState_LAMINA_STATE_COMMITTED {
		for id := range used {
			spare[id] = true
		}
		for _, t := range tried {
			switch api.AttemptState(t.State) {
			case api.AttemptState_ATTEMPT_STATE_FAILED, api.AttemptState_ATTEMPT_STATE_ALLOCATED:
				delete(spare, pdid.Id(t.SinkId))
			}
		}
	}

	epoch := epochOf(set)
	started := obj.GetDateStarted().AsTime()
	ranked := placement.Rank(a.cluster, placement.Key{Set: mustId(set.GetId()), Epoch: placement.Epoch(started.Unix(), int64(epoch.Seconds())), Version: a.placeV},
		placement.Member{Source: mustId(src.GetId()), Ordinal: int(src.GetOrdinal())}, spreadOf(set))
	var next *placement.Sink
	for i := range ranked {
		if !used[ranked[i].Id] {
			next = &ranked[i]
			break
		}
	}
	for i := range ranked {
		if next == nil && spare[ranked[i].Id] {
			next = &ranked[i]
		}
	}
	if next == nil {
		return nil, status.Error(codes.Unavailable, "every eligible sink has been tried")
	}

	// Mark the open attempts abandoned by the producer's own account: it
	// asked to move on.
	link := linkOf(set, a.bounds)
	prof := segmentOf(src, set, a.bounds)
	if managed {
		prof = frozen
	}
	ttl := s.d.allocationTTL(link, prof)

	at := pdid.New(DomAttempt)
	transaction := s.tx
	if managed || by != "" {
		// A satellite's call is the producer's, authorized above (§41.9).
		transaction = s.ownTx
	}
	if by != "" {
		s.d.log().Info("reallocated for a producer", "by", by, "lamina", mustId(obj.GetId()).String())
	}
	err = transaction(ctx, func(ctx context.Context, nx api.Server) error {
		// The set's site as it is now, held: a placing meanwhile moves
		// this attempt with the rest (§7).
		siteId, err := s.heldSite(ctx, set.GetId())
		if err != nil {
			return err
		}
		if managed {
			if _, _, _, err := New(nx, s.d).cameraAllocationProfile(ctx, src, obj.GetCaptureEpoch(), obj.GetDateStarted().AsTime(), true, who, tenant); err != nil {
				return err
			}
		}
		_, err = nx.Attempt().Add(ctx, api.AttemptAddRequest_builder{
			Id:          at.Bytes(),
			Tenant:      tenantRef(tenant),
			Site:        siteRefOf(siteId),
			Lamina:      api.LaminaRef_builder{Id: obj.GetId()}.Build(),
			Sink:        api.SinkRef_builder{Id: next.Id.Bytes()}.Build(),
			Node:        api.NodeRef_builder{Id: next.Node.Bytes()}.Build(),
			State:       api.AttemptState_ATTEMPT_STATE_ALLOCATED,
			DateExpired: timestamppb.New(a.now.Add(ttl)),
			Rank:        int32(len(tried)),
			LaminaKey:   z.Ptr(LaminaKey(started, objId, at)),
		}.Build())

		return err
	})
	if err != nil {
		return nil, err
	}

	// Answer through the ordinary path, which signs tokens for every open
	// attempt including the new one.
	var out *api.Allocation
	err = transaction(ctx, func(ctx context.Context, nx api.Server) error {
		v, err := New(nx, s.d).allocateSlot(ctx, nx, a, src, started, pdid.Nil, who, tenant, obj.GetCaptureEpoch(), true)
		out = v

		return err
	})
	if err != nil {
		return nil, err
	}

	return out, nil
}

// Renew is a fresh token for an attempt still in progress on the same
// target (§12.1).
func (s coreLamina) Renew(ctx context.Context, req *api.LaminaRenewRequest) (*api.Allocation, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	obj, err := s.LaminaRow(ctx, req.GetRef())
	if err != nil {
		return nil, err
	}
	who, tenant, by, err := s.onBehalf(ctx, f, obj)
	if err != nil {
		return nil, err
	}
	at, err := s.Next().Attempt().Get(ctx, api.AttemptGetRequest_builder{
		Ref: req.GetAttempt(),
	}.Build())
	if err != nil {
		return nil, err
	}
	if string(at.GetLamina().GetId()) != string(obj.GetId()) {
		return nil, invalid("attempt", "not an attempt of this lamina")
	}
	if req.GetTakeBack() {
		if err := s.takeBack(ctx, f, obj); err != nil {
			return nil, err
		}
		// The attempts of a lamina that was lost with the satellite are open
		// again.
		if at, err = s.Next().Attempt().Get(ctx, api.AttemptGetRequest_builder{Ref: req.GetAttempt()}.Build()); err != nil {
			return nil, err
		}
	}
	if at.GetState() != api.AttemptState_ATTEMPT_STATE_ALLOCATED {
		return nil, failed("attempt is %s", at.GetState())
	}
	// Renewal is before the TTL, a new attempt after it (§12.2): an
	// attempt past its expiry is ABANDONED by the next round of jobs, and
	// renewing it in between would race that.
	if exp := at.GetDateExpired(); exp != nil && !exp.AsTime().After(s.d.now()) {
		return nil, failed("attempt expired at %s", exp.AsTime().UTC().Format(time.RFC3339))
	}

	src, err := s.Next().Source().Get(ctx, api.SourceGetRequest_builder{
		Ref: api.SourceRef_builder{Id: obj.GetSource().GetId()}.Build(),
	}.Build())
	if err != nil {
		return nil, err
	}
	set, err := s.setOf(ctx, obj.GetSet().GetId())
	if err != nil {
		return nil, err
	}
	a, err := s.allocCtx(ctx, set)
	if err != nil {
		return nil, err
	}
	a.resend, a.lamina = true, mustId(obj.GetId())
	if kindOf(f.Actor) == DomProducer {
		if err := s.producerOwns(ctx, f.Actor, set); err != nil {
			return nil, err
		}
	}
	managed, err := s.cameraHasBinding(ctx, src)
	if err != nil {
		return nil, err
	}
	transaction := s.tx
	if managed || by != "" {
		// A satellite's call is the producer's, authorized above (§41.9).
		transaction = s.ownTx
	}
	var out *api.Allocation
	err = transaction(ctx, func(ctx context.Context, nx api.Server) error {
		// The set's row first, before the attempt's, as a placing takes
		// them, so that the two never wait on each other.
		if _, err := s.heldSite(ctx, set.GetId()); err != nil {
			return err
		}
		// And the lamina before its attempt, as a stored event takes them.
		if _, err := s.lockLamina(ctx, mustId(obj.GetId()).Uuid()); err != nil {
			return err
		}
		prof := segmentOf(src, set, a.bounds)
		if managed {
			frozen, _, _, err := New(nx, s.d).cameraAllocationProfile(ctx, src, obj.GetCaptureEpoch(), obj.GetDateStarted().AsTime(), true, who, tenant)
			if err != nil {
				return err
			}
			prof = frozen
		}
		ttl := s.d.allocationTTL(linkOf(set, a.bounds), prof)
		if _, err := nx.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{Ref: api.AttemptRef_builder{Id: at.GetId()}.Build(), DateExpired: timestamppb.New(a.now.Add(ttl)), DateUpdated: at.GetDateUpdated()}.Build()); err != nil {
			return err
		}
		v, err := New(nx, s.d).allocateSlot(ctx, nx, a, src, obj.GetDateStarted().AsTime(), pdid.Nil, who, tenant, obj.GetCaptureEpoch(), true)
		out = v
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// takeBack makes a lamina the producer's own, which it had offered a satellite
// and uploads itself (§41.9): it knows that, and whoever else is asked may be
// gone. No satellite is the lamina's holder from then on, not one whose Accept
// is still on its way either, and one that was has not lost it: LOST with it,
// the lamina is PENDING again, and the attempts that failed with it are open.
// One that a node has, or that the producer gave up itself, is left as it is.
func (s coreLamina) takeBack(ctx context.Context, f *frame.Frame, obj *api.Lamina) error {
	if kindOf(f.Actor) != DomProducer {
		return status.Error(codes.PermissionDenied, "only the producer of a lamina takes it back from a satellite")
	}
	set, err := s.setOf(ctx, obj.GetSet().GetId())
	if err != nil {
		return err
	}
	if err := s.producerOwns(ctx, f.Actor, set); err != nil {
		return err
	}

	return s.ownTx(ctx, func(ctx context.Context, own api.Server) error {
		o, err := s.lockLamina(ctx, mustId(obj.GetId()).Uuid())
		if err != nil || o == nil || o.TakenBack {
			return err
		}
		patch := api.LaminaPatchRequest_builder{
			Ref: api.LaminaRef_builder{Id: obj.GetId()}.Build(), TakenBack: z.Ptr(true), SatelliteNull: z.Ptr(true), DateUpdatedForce: z.Ptr(true),
		}
		switch {
		case o.State == int32(api.LaminaState_LAMINA_STATE_PENDING):
		case o.State == int32(api.LaminaState_LAMINA_STATE_LOST) && !isZero(o.SatelliteId) && o.DateFinished != nil:
			failed, err := s.ent(ctx).Attempt.Query().
				Where(attempt.LaminaIdEQ(o.Id), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_FAILED)), attempt.DateFinishedEQ(*o.DateFinished)).
				Order(ent.Asc(attempt.FieldId)).
				All(ctx)
			if err != nil {
				return err
			}
			for _, a := range failed {
				if _, err := own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
					Ref:              api.AttemptRef_builder{Id: a.Id[:]}.Build(),
					State:            z.Ptr(api.AttemptState_ATTEMPT_STATE_ALLOCATED),
					FailureReason:    z.Ptr(""),
					DateFinishedNull: z.Ptr(true),
					DateUpdatedForce: z.Ptr(true),
				}.Build()); err != nil {
					return err
				}
			}
			patch.State, patch.DateFinishedNull = z.Ptr(api.LaminaState_LAMINA_STATE_PENDING), z.Ptr(true)
			s.d.log().Info("a lamina lost with its satellite is the producer's again", "lamina", mustId(obj.GetId()).String(), "producer", f.Actor.String())
		default:
			return nil
		}
		_, err = own.Lamina().Patch(ctx, patch.Build())

		return err
	})
}

// errTakenBack is a satellite's call on a lamina its producer uploads itself.
var errTakenBack = status.Error(codes.FailedPrecondition, "the producer took the lamina back and uploads it itself")

// ReportAttempt marks one attempt failed (§13). The lamina stays PENDING.
func (s coreLamina) ReportAttempt(ctx context.Context, req *api.LaminaReportAttemptRequest) (*api.Attempt, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	obj, err := s.LaminaRow(ctx, req.GetRef())
	if err != nil {
		return nil, err
	}
	who, _, by, err := s.onBehalf(ctx, f, obj)
	if err != nil {
		return nil, err
	}
	s.d.metrics().Lost.Add(ctx, 0)
	at, err := s.Next().Attempt().Get(ctx, api.AttemptGetRequest_builder{
		Ref: req.GetAttempt(),
	}.Build())
	if err != nil {
		return nil, err
	}
	if string(at.GetLamina().GetId()) != string(obj.GetId()) {
		return nil, invalid("attempt", "not an attempt of this lamina")
	}
	if at.GetState() != api.AttemptState_ATTEMPT_STATE_ALLOCATED {
		return at, nil
	}

	st := api.AttemptState_ATTEMPT_STATE_FAILED
	reason := req.GetFailureReason()
	if reason == "" {
		reason = "reported"
	}
	reason = byWhom(by, reason)
	now := s.d.now()
	out, err := s.Next().Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
		Ref:           api.AttemptRef_builder{Id: at.GetId()}.Build(),
		State:         &st,
		FailureReason: &reason,
		DateFinished:  timestamppb.New(now),
		DateUpdated:   at.GetDateUpdated(),
	}.Build())
	if err != nil {
		return nil, err
	}
	// The node's failure score (§27): +1, capped per producer per day; a
	// satellite's report counts as its producer's.
	if len(at.GetNode().GetId()) > 0 {
		if err := s.producerReport(ctx, mustId(at.GetNode().GetId()), who, now); err != nil {
			s.d.log().Warn("score node", "err", err.Error())
		}
	}

	return out, nil
}

// ReportFailure is the producer giving up on a lamina: it becomes LOST
// (§13). A late LaminaStored still brings it back (§14).
func (s coreLamina) ReportFailure(ctx context.Context, req *api.LaminaReportFailureRequest) (*api.Lamina, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	obj, err := s.LaminaRow(ctx, req.GetRef())
	if err != nil {
		return nil, err
	}
	_, _, by, err := s.onBehalf(ctx, f, obj)
	if err != nil {
		return nil, err
	}
	if obj.GetState() != api.LaminaState_LAMINA_STATE_PENDING {
		return obj, nil
	}
	reason := byWhom(by, req.GetReason())

	now := s.d.now()
	var out *api.Lamina
	err = s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		// The lamina before its attempts, as everything that writes both
		// takes them (camera.go), and looked at again once held: a node's
		// stored event may have landed since.
		held, err := s.lockLamina(ctx, mustId(obj.GetId()).Uuid())
		if err != nil {
			return err
		}
		if held == nil || held.State != int32(api.LaminaState_LAMINA_STATE_PENDING) {
			out, err = nx.Lamina().Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: obj.GetId()}.Build()}.Build())
			return err
		}
		if by != "" && held.TakenBack {
			return errTakenBack
		}
		open, err := s.ent(ctx).Attempt.Query().
			Where(attempt.LaminaIdEQ(mustId(obj.GetId()).Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED))).
			All(ctx)
		if err != nil {
			return err
		}
		for i, a := range open {
			st := api.AttemptState_ATTEMPT_STATE_FAILED
			if _, err := nx.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
				Ref:              api.AttemptRef_builder{Id: a.Id[:]}.Build(),
				State:            &st,
				FailureReason:    &reason,
				DateFinished:     timestamppb.New(now),
				DateUpdatedForce: z.Ptr(true),
			}.Build()); err != nil {
				return err
			}
			if i == 0 && s.d.failureHeld != nil {
				s.d.failureHeld(ctx)
			}
		}

		st := api.LaminaState_LAMINA_STATE_LOST
		v, err := nx.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
			Ref:          api.LaminaRef_builder{Id: obj.GetId()}.Build(),
			State:        &st,
			DateFinished: timestamppb.New(now),
			DateUpdated:  timestamppb.New(held.DateUpdated),
		}.Build())
		out = v

		return err
	})
	if err != nil {
		return nil, err
	}
	if out.GetState() != api.LaminaState_LAMINA_STATE_LOST {
		return out, nil
	}
	// Counted as whose loss it is: the producer's, or the satellite's that
	// gave up what it had accepted (§41.9).
	whose := "producer"
	if by != "" {
		whose = "satellite"
		s.d.log().Warn("lamina lost: a satellite gave up what it accepted", "by", by, "lamina", mustId(obj.GetId()).String(), "why", req.GetReason())
	}
	s.d.metrics().Lost.Add(ctx, 1, metric.WithAttributes(attribute.String("by", whose)))

	return out, nil
}

// Skip is a producer saying it stored nothing for a segment on purpose
// (§38.10): the scene was dark. The lamina becomes SKIPPED with the span
// and the reason, its open attempts are abandoned, and the timeline tells
// it from a camera that died. A lamina past PENDING is answered as it is.
func (s coreLamina) Skip(ctx context.Context, req *api.LaminaSkipRequest) (*api.Lamina, error) {
	if _, err := actor(ctx); err != nil {
		return nil, err
	}
	if req.GetReason() == api.LaminaSkipReason_LAMINA_SKIP_REASON_UNSPECIFIED {
		return nil, invalid("reason", "why the segment was skipped")
	}

	obj, err := s.LaminaRow(ctx, req.GetRef())
	if err != nil {
		return nil, err
	}
	if obj.GetState() != api.LaminaState_LAMINA_STATE_PENDING {
		return obj, nil
	}
	now := s.d.now()
	ended := now
	if req.HasDateEnded() {
		ended = req.GetDateEnded().AsTime()
	}
	started := obj.GetDateStarted().AsTime()
	// A producer's clock may run a little ahead of the CP's (§10).
	if ended.Before(started) || ended.After(now.Add(5*time.Minute)) {
		return nil, invalid("date_ended", "between the lamina's start and now")
	}

	var out *api.Lamina
	err = s.tx(ctx, func(ctx context.Context, nx api.Server) error {
		// The lamina before its attempts, as everything that writes both
		// takes them (camera.go), and looked at again once held: a node's
		// stored event may have landed since.
		held, err := s.lockLamina(ctx, mustId(obj.GetId()).Uuid())
		if err != nil {
			return err
		}
		if held == nil || held.State != int32(api.LaminaState_LAMINA_STATE_PENDING) {
			out, err = nx.Lamina().Get(ctx, api.LaminaGetRequest_builder{Ref: api.LaminaRef_builder{Id: obj.GetId()}.Build()}.Build())
			return err
		}
		open, err := s.ent(ctx).Attempt.Query().
			Where(attempt.LaminaIdEQ(mustId(obj.GetId()).Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED))).
			All(ctx)
		if err != nil {
			return err
		}
		for _, a := range open {
			st := api.AttemptState_ATTEMPT_STATE_ABANDONED
			reason := "skipped: " + skipWord(req.GetReason())
			if _, err := nx.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
				Ref:              api.AttemptRef_builder{Id: a.Id[:]}.Build(),
				State:            &st,
				FailureReason:    &reason,
				DateFinished:     timestamppb.New(now),
				DateUpdatedForce: z.Ptr(true),
			}.Build()); err != nil {
				return err
			}
		}

		st := api.LaminaState_LAMINA_STATE_SKIPPED
		why := req.GetReason()
		v, err := nx.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
			Ref:            api.LaminaRef_builder{Id: obj.GetId()}.Build(),
			State:          &st,
			SkipReason:     &why,
			DateEnded:      timestamppb.New(ended),
			EndedEstimated: z.Ptr(false),
			DateFinished:   timestamppb.New(now),
			DateUpdated:    timestamppb.New(held.DateUpdated),
		}.Build())
		out = v

		return err
	})
	if err != nil {
		return nil, err
	}
	if out.GetState() != api.LaminaState_LAMINA_STATE_SKIPPED {
		return out, nil
	}
	s.d.metrics().Skipped.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", skipWord(req.GetReason()))))

	return out, nil
}

// skipWord is a skip reason as a word, for attributes and reasons.
func skipWord(r api.LaminaSkipReason) string {
	switch r {
	case api.LaminaSkipReason_LAMINA_SKIP_REASON_DARK:
		return "dark"
	}

	return "unspecified"
}

// Reschedule changes a lamina's dates, one or in bulk (§20.3). A delete-now
// sets both to now; the node hears about it through its control API.
//
// The bulk form works in pages, each its own transaction, and stops short of
// the call's deadline: a set's day is tens of thousands of laminae, more than
// one call can patch. The answer says how many remain, and the caller comes
// again; a row the request already changed is not selected twice.
func (s coreLamina) Reschedule(ctx context.Context, req *api.LaminaRescheduleRequest) (*api.LaminaRescheduleResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.GetReason()) == "" {
		return nil, invalid("reason", "a reason is required and audited")
	}
	// What the row keeps is what a re-run compares against, so the dates
	// carry no more than the row does.
	now := s.d.now().Truncate(time.Millisecond)

	var expired, deleted *time.Time
	if req.GetDeleteNow() {
		expired, deleted = &now, &now
	} else {
		if req.GetDateExpired() != nil {
			t := req.GetDateExpired().AsTime().Truncate(time.Millisecond)
			expired = &t
		}
		if req.GetDateDeleted() != nil {
			t := req.GetDateDeleted().AsTime().Truncate(time.Millisecond)
			deleted = &t
		}
	}
	if expired == nil && deleted == nil {
		return nil, invalid("dates", "nothing to change")
	}

	// apply patches one page of rows in one transaction and says how many
	// it changed. One lamina already on its way out is refused; in bulk it
	// is left alone.
	//
	// The rows are read again once the transaction holds them: one a GC round
	// approved since the page was read is on its way out, and dates written
	// on it would be a hold answered and not kept; nor does a delete-now
	// decide on a state the lamina has left (§21.2).
	apply := func(rows []*ent.Lamina, one bool) (int64, error) {
		var changed int64
		if s.d.rescheduleRead != nil {
			s.d.rescheduleRead(ctx)
		}
		ids := make([]uuid.UUID, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r.Id)
		}
		err := s.tx(ctx, func(ctx context.Context, nx api.Server) error {
			held, err := s.lockLaminae(ctx, ids...)
			if err != nil {
				return err
			}
			for _, id := range ids {
				r := held[id]
				if r == nil {
					if one {
						return status.Error(codes.NotFound, "Lamina not found")
					}
					continue
				}
				if r.State == int32(api.LaminaState_LAMINA_STATE_DELETING) || r.State == int32(api.LaminaState_LAMINA_STATE_DELETED) {
					if one {
						return failed("lamina is already %s", api.LaminaState(r.State))
					}
					continue
				}
				p := api.LaminaPatchRequest_builder{
					Ref:              api.LaminaRef_builder{Id: r.Id[:]}.Build(),
					DatesSynced:      z.Ptr(false),
					DateUpdatedForce: z.Ptr(true),
				}
				if req.GetDeleteNow() && r.State == int32(api.LaminaState_LAMINA_STATE_COMMITTED) {
					// The bytes go within seconds: the leader sends Delete for
					// this file and its duplicates (§20.3).
					p.State = z.Ptr(api.LaminaState_LAMINA_STATE_DELETING)
				}
				e := r.DateExpired
				if expired != nil {
					e = *expired
					p.DateExpired = timestamppb.New(e)
				}
				if deleted != nil {
					if deleted.Before(e) {
						e = *deleted
						p.DateExpired = timestamppb.New(e)
					}
					p.DateDeleted = timestamppb.New(*deleted)
				} else if r.DateDeleted != nil && r.DateDeleted.Before(e) {
					// Keeping date_expired ≤ date_deleted.
					p.DateDeleted = timestamppb.New(e)
				}
				if _, err := nx.Lamina().Patch(ctx, p.Build()); err != nil {
					return err
				}
				changed++
			}

			return nil
		})

		return changed, err
	}

	switch {
	case req.GetRef() != nil:
		obj, err := s.LaminaRow(ctx, req.GetRef())
		if err != nil {
			return nil, err
		}
		r, err := s.ent(ctx).Lamina.Get(ctx, mustId(obj.GetId()).Uuid())
		if err != nil {
			return nil, err
		}
		s.d.log().Info("reschedule", "actor", f.Actor.String(), "lamina", r.LaminaKey, "reason", req.GetReason(), "delete_now", req.GetDeleteNow())
		changed, err := apply([]*ent.Lamina{r}, true)
		if err != nil {
			return nil, err
		}

		return api.LaminaRescheduleResponse_builder{Changed: changed}.Build(), nil
	case req.GetSet() != nil || req.GetSource() != nil:
		if req.GetDateFrom() == nil || req.GetDateTo() == nil {
			return nil, invalid("date_from", "a bulk reschedule needs a time range")
		}
	default:
		return nil, invalid("ref", "name a lamina, a set, or a source")
	}

	// Rows in the range the request would still change: the ones a call
	// that stopped at its deadline did are not selected again.
	var pending predicate.Lamina
	if req.GetDeleteNow() {
		pending = lamina.Or(lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_COMMITTED)), lamina.DateDeletedIsNil(), lamina.DateDeletedGT(now))
	} else {
		var ps []predicate.Lamina
		if expired != nil {
			ps = append(ps, lamina.DateExpiredNEQ(*expired))
		}
		if deleted != nil {
			ps = append(ps, lamina.DateDeletedIsNil(), lamina.DateDeletedNEQ(*deleted))
		}
		pending = lamina.Or(ps...)
	}
	q := s.ent(ctx).Lamina.Query().Where(
		lamina.TenantIdEQ(f.Tenant.Uuid()),
		lamina.DateStartedLT(req.GetDateTo().AsTime()),
		lamina.Or(lamina.DateEndedGT(req.GetDateFrom().AsTime()), lamina.DateEndedIsNil()),
		lamina.StateNotIn(int32(api.LaminaState_LAMINA_STATE_DELETING), int32(api.LaminaState_LAMINA_STATE_DELETED)),
		pending,
	)
	if req.GetSource() != nil {
		src, err := s.Next().Source().Get(ctx, api.SourceGetRequest_builder{Ref: req.GetSource()}.Build())
		if err != nil {
			return nil, err
		}
		q = q.Where(lamina.SourceIdEQ(mustId(src.GetId()).Uuid()))
	} else {
		set, err := s.setOf(ctx, refId(req.GetSet()))
		if err != nil {
			if req.GetSet().GetId() == nil {
				set, err = s.Next().Set().Get(ctx, api.SetGetRequest_builder{Ref: req.GetSet()}.Build())
			}
			if err != nil {
				return nil, err
			}
		}
		q = q.Where(lamina.SetIdEQ(mustId(set.GetId()).Uuid()))
	}

	var changed, remaining int64
	deadline, bounded := ctx.Deadline()
	// Pages walk the ids upward, so a row the patch left matching the
	// selection (it should not) could not stall the walk.
	var last *ent.Lamina
	after := func() *ent.LaminaQuery {
		p := q.Clone()
		if last != nil {
			p = p.Where(lamina.IdGT(last.Id))
		}

		return p
	}
	for {
		rows, err := after().Order(ent.Asc(lamina.FieldId)).Limit(ReschedulePage).All(ctx)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			break
		}
		n, err := apply(rows, false)
		if err != nil {
			return nil, err
		}
		changed += n
		last = rows[len(rows)-1]
		if len(rows) < ReschedulePage {
			break
		}
		if bounded && time.Until(deadline) < rescheduleMargin {
			left, err := after().Count(ctx)
			if err != nil {
				return nil, err
			}
			remaining = int64(left)
			break
		}
	}
	s.d.log().Info("reschedule", "actor", f.Actor.String(), "laminae", changed, "remaining", remaining, "reason", req.GetReason(), "delete_now", req.GetDeleteNow())

	return api.LaminaRescheduleResponse_builder{Changed: changed, Remaining: remaining}.Build(), nil
}

func refId(r *api.SetRef) []byte {
	if r == nil {
		return nil
	}

	return r.GetId()
}

// Timeline answers laminae and gaps over a time range with read tokens,
// paged (§17, §19).
func (s coreLamina) Timeline(ctx context.Context, req *api.LaminaTimelineRequest) (*api.LaminaTimelineResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if req.GetDateFrom() == nil || req.GetDateTo() == nil {
		return nil, invalid("date_from", "a time range is required")
	}
	from, to := req.GetDateFrom().AsTime(), req.GetDateTo().AsTime()
	if !to.After(from) {
		return nil, invalid("date_to", "must be after date_from")
	}

	b, _, _, address, err := s.policies(ctx)
	if err != nil {
		return nil, err
	}

	// Which sources, through the wall.
	var (
		members []*api.Source
		set     *api.Set
	)
	switch {
	case req.GetSource() != nil:
		if err := s.reachGone(ctx); err != nil {
			return nil, err
		}
		src, err := s.Next().Source().Get(ctx, api.SourceGetRequest_builder{Ref: req.GetSource()}.Build())
		if err != nil {
			return nil, err
		}
		members = []*api.Source{src}
		set, err = s.setOf(ctx, src.GetSet().GetId())
		if err != nil {
			return nil, err
		}
	case req.GetSet() != nil:
		set, err = s.Next().Set().Get(ctx, api.SetGetRequest_builder{Ref: req.GetSet()}.Build())
		if err != nil {
			return nil, err
		}
		members, err = s.members(ctx, set.GetId())
		if err != nil {
			return nil, err
		}
	default:
		return nil, invalid("set", "name a set or a source")
	}

	size := int(req.GetSize())
	if size <= 0 || size > 1000 {
		size = 1000
	}

	byId := map[pdid.Id]*api.Source{}
	for _, m := range members {
		byId[mustId(m.GetId())] = m
	}

	q := s.ent(ctx).Lamina.Query().Where(
		lamina.TenantIdEQ(f.Tenant.Uuid()),
		lamina.DateStartedLT(to),
		lamina.Or(lamina.DateEndedGT(from), lamina.DateEndedIsNil()),
	)
	if req.GetSource() != nil {
		q = q.Where(lamina.SourceIdEQ(mustId(members[0].GetId()).Uuid()))
	} else {
		// Read raw, so cut here to the members read through the wall and
		// the scope beside it: a key that carries a list of cameras is
		// answered the laminae of the set's sources it reaches, and no
		// other's (§33.1). The members are what the caller sees; and each
		// row is cut to them again below.
		ids := make([]pdid.Id, 0, len(members))
		for _, m := range members {
			ids = append(ids, mustId(m.GetId()))
		}
		q = q.Where(lamina.SetIdEQ(mustId(set.GetId()).Uuid()), lamina.SourceIdIn(uuidsOf(ids, pdid.Id.Uuid)...))
	}
	var ends map[pdid.Id]time.Time
	if req.GetAfter() != "" {
		t, id, e, err := decodeCursor(req.GetAfter())
		if err != nil {
			return nil, invalid("after", err.Error())
		}
		ends = e
		q = q.Where(lamina.Or(lamina.DateStartedGT(t), lamina.And(lamina.DateStartedEQ(t), lamina.IdGT(id.Uuid()))))
	}
	rows, err := q.Order(ent.Asc(lamina.FieldDateStarted), ent.Asc(lamina.FieldId)).Limit(size + 1).WithSink(func(sq *ent.SinkQuery) { sq.WithNode() }).All(ctx)
	if err != nil {
		return nil, err
	}

	more := len(rows) > size
	if more {
		rows = rows[:size]
	}

	// Open attempts of pending laminae, for IN_PROGRESS gaps.
	now := s.d.now()
	pending := map[pdid.Id]bool{}
	for _, r := range rows {
		if r.State == int32(api.LaminaState_LAMINA_STATE_PENDING) {
			pending[pdid.Id(r.Id)] = true
		}
	}
	inProgress := map[pdid.Id]bool{}
	if len(pending) > 0 {
		var pids []pdid.Id
		for id := range pending {
			pids = append(pids, id)
		}
		open, err := s.ent(ctx).Attempt.Query().
			Where(attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED)), attempt.DateExpiredGT(now), attempt.HasLaminaWith(lamina.IdIn(uuidsOf(pids, pdid.Id.Uuid)...))).
			All(ctx)
		if err != nil {
			return nil, err
		}
		for _, a := range open {
			inProgress[pdid.Id(a.LaminaId)] = true
		}
	}

	expire, del, none := retentionOf(set)
	_ = expire

	// Build per source.
	out := map[pdid.Id]*api.TimelineSource{}
	cursor := map[pdid.Id]time.Time{}
	for _, m := range members {
		id := mustId(m.GetId())
		out[id] = api.TimelineSource_builder{SourceId: m.GetId(), Ordinal: m.GetOrdinal()}.Build()
		// A continuation page carries on from where each source's last
		// listed lamina ended, so a gap between two pages is told once.
		if e, ok := ends[id]; ok {
			cursor[id] = e
		} else {
			cursor[id] = from
		}
	}

	for _, r := range rows {
		srcId := pdid.Id(r.SourceId)
		ts, ok := out[srcId]
		if !ok {
			continue
		}
		src := byId[srcId]
		prof := segmentOf(src, set, b)

		start := r.DateStarted
		end := start
		estimated := false
		if r.DateEnded != nil {
			end = *r.DateEnded
		} else {
			estimated = true
			rate := src.GetObserved().GetExpected()
			if rate <= 0 && prof != nil {
				rate = prof.GetMaxBitrate()
			}
			if r.Size > 0 && rate > 0 {
				end = start.Add(time.Duration(float64(r.Size) * 8 / float64(rate) * float64(time.Second)))
			} else if prof != nil {
				end = start.Add(time.Duration(prof.GetDurationSeconds()) * time.Second)
			}
		}

		// The gap before this lamina.
		if c := cursor[srcId]; start.After(c) {
			ts.SetGaps(append(ts.GetGaps(), gap(c, start, api.GapReason_GAP_REASON_NOT_RECEIVED)))
		}

		state := api.ReadState_READ_STATE_UNSPECIFIED
		var reason api.GapReason
		switch api.LaminaState(r.State) {
		case api.LaminaState_LAMINA_STATE_PENDING:
			if inProgress[pdid.Id(r.Id)] {
				reason = api.GapReason_GAP_REASON_IN_PROGRESS
			} else {
				reason = api.GapReason_GAP_REASON_NOT_RECEIVED
			}
		case api.LaminaState_LAMINA_STATE_LOST:
			reason = api.GapReason_GAP_REASON_LOST
		case api.LaminaState_LAMINA_STATE_SKIPPED:
			// Nothing was stored on purpose; the row says why (§38.10).
			reason = api.GapReason_GAP_REASON_NOT_RECEIVED
			if api.LaminaSkipReason(r.SkipReason) == api.LaminaSkipReason_LAMINA_SKIP_REASON_DARK {
				reason = api.GapReason_GAP_REASON_DARK
			}
		case api.LaminaState_LAMINA_STATE_DELETING, api.LaminaState_LAMINA_STATE_DELETED:
			reason = api.GapReason_GAP_REASON_DELETED
		case api.LaminaState_LAMINA_STATE_COMMITTED:
			if r.DateDeleted != nil && !r.DateDeleted.After(now) {
				reason = api.GapReason_GAP_REASON_DELETED
				break
			}
			state = api.ReadState_READ_STATE_AVAILABLE
			if sk := r.Edges.Sink; sk == nil || sk.Edges.Node == nil || sk.Edges.Node.DateSeen == nil || now.Sub(*sk.Edges.Node.DateSeen) > s.d.nodeDownAfter() || sk.Attachment != int32(api.SinkAttachment_SINK_ATTACHMENT_ATTACHED) {
				state = api.ReadState_READ_STATE_UNAVAILABLE
				reason = api.GapReason_GAP_REASON_UNAVAILABLE
			}
		}

		if state == api.ReadState_READ_STATE_AVAILABLE {
			to := api.TimelineLamina_builder{
				LaminaId:       r.Id[:],
				DateStarted:    timestamppb.New(start),
				DateEnded:      timestamppb.New(end),
				EndedEstimated: estimated,
				Size:           r.Size,
				State:          state,
				Incomplete:     r.Incomplete,
				SinkId:         r.SinkId[:],
				LaminaKey:      r.LaminaKey,
			}
			claims := api.TokenClaims_builder{
				Iat:       timestamppb.New(now),
				Aud:       r.Edges.Sink.Edges.Node.Id[:],
				Op:        api.TokenOp_TOKEN_OP_GET,
				SinkId:    r.SinkId[:],
				LaminaKey: r.LaminaKey,
			}
			claimsFor(ctx, f, &claims, now, now.Add(b.ReadTokenTTL))
			tok, err := s.d.Keys.Sign(ctx, claims.Build())
			if err != nil {
				return nil, err
			}
			to.Token = tok
			to.DateTokenExpired = claims.Exp
			eps := s.endpoints(r.Edges.Sink.Edges.Node, callerOf(ctx), address)
			to.Endpoints = eps
			if len(eps) > 0 {
				to.Url = endpointURL(eps[0], r.LaminaKey, url.Values{"token": {tok}})
			}
			ts.SetLaminae(append(ts.GetLaminae(), to.Build()))
		} else {
			ts.SetGaps(append(ts.GetGaps(), gap(start, end, reason)))
		}
		if end.After(cursor[srcId]) {
			cursor[srcId] = end
		}
	}

	next := ""
	if more {
		last := rows[len(rows)-1]
		next = encodeCursor(last.DateStarted, pdid.Id(last.Id), cursor)
	}

	// The tail of the window, when this is the last page: spans past what
	// retention keeps answer from policy (§20.4).
	if next == "" {
		for id, ts := range out {
			c := cursor[id]
			if to.After(c) {
				reason := api.GapReason_GAP_REASON_NOT_RECEIVED
				if !none && to.Before(now.Add(-del)) {
					reason = api.GapReason_GAP_REASON_DELETED
				}
				ts.SetGaps(append(ts.GetGaps(), gap(c, to, reason)))
			}
		}
	}

	var sources []*api.TimelineSource
	for _, m := range members {
		sources = append(sources, out[mustId(m.GetId())])
	}

	return api.LaminaTimelineResponse_builder{Sources: sources, Next: next}.Build(), nil
}

func gap(from, to time.Time, reason api.GapReason) *api.TimelineGap {
	return api.TimelineGap_builder{DateFrom: timestamppb.New(from), DateTo: timestamppb.New(to), Reason: reason}.Build()
}

// A cursor names the last row read and, per source, where its gaps left
// off, so a page carries on without repeating or skipping a span.
func encodeCursor(t time.Time, id pdid.Id, ends map[pdid.Id]time.Time) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d|%s", t.UnixNano(), id)
	for k, v := range ends {
		fmt.Fprintf(&b, "|%s=%d", k, v.UnixNano())
	}

	return base64.RawURLEncoding.EncodeToString([]byte(b.String()))
}

func decodeCursor(s string) (time.Time, pdid.Id, map[pdid.Id]time.Time, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return time.Time{}, pdid.Nil, nil, err
	}
	parts := strings.Split(string(b), "|")
	if len(parts) < 2 {
		return time.Time{}, pdid.Nil, nil, fmt.Errorf("malformed cursor")
	}
	var ns int64
	if _, err := fmt.Sscanf(parts[0], "%d", &ns); err != nil {
		return time.Time{}, pdid.Nil, nil, err
	}
	id, err := pdid.Parse(parts[1])
	if err != nil {
		return time.Time{}, pdid.Nil, nil, err
	}
	ends := map[pdid.Id]time.Time{}
	for _, p := range parts[2:] {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		sid, err := pdid.Parse(k)
		if err != nil {
			continue
		}
		var e int64
		if _, err := fmt.Sscanf(v, "%d", &e); err != nil {
			continue
		}
		ends[sid] = time.Unix(0, e).UTC()
	}

	return time.Unix(0, ns).UTC(), id, ends, nil
}

func callerOf(ctx context.Context) string {
	if f, ok := frame.From(ctx); ok {
		_ = f
	}
	if p, ok := peerAddr(ctx); ok {
		return p
	}

	return ""
}
