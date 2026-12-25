package core

import (
	"context"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/lesomnus/z"
	"github.com/protobuf-orm/ent/dialect/sql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/audit"
	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/ent/sink"
	"github.com/lesomnus/shale/internal/ent/tenant"
	"github.com/lesomnus/shale/internal/placement"
	"github.com/lesomnus/shale/server/bare"
)

// Events a node pushes (§34.9), applied idempotently: LaminaStored is the
// node's final word about what is on its device (§14), LaminaDeleted
// confirms a deletion (§21.2), LaminaMissing says a key is gone.

// eventPauses are the pauses before an event's transaction is run again,
// once the store refused it (storeRefused): three tries in all.
var eventPauses = [...]time.Duration{25 * time.Millisecond, 250 * time.Millisecond}

// eventRetries is how many transactions one call runs again in all. The
// node gives a call thirty seconds, and a batch is up to 500 events: ten
// retries pause 1.4 s at most (five events that each use both pauses), and
// a deadlock abort also waits for PostgreSQL's deadlock detection, a second
// by default, before it is answered; about thirteen seconds in the worst
// case, beyond the batch's first tries, under the node's thirty.
const eventRetries = 10

// errEventsUnavailable is the call failed as a whole: the node keeps the
// batch and sends it again, and the events applied already are applied
// again, idempotently. It names nothing of the event.
var errEventsUnavailable = status.Error(codes.Unavailable, "the store could not apply an event of the batch just now; send the batch again")

func (s coreNode) PushEvents(ctx context.Context, req *api.NodePushEventsRequest) (*api.NodePushEventsResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}
	if kindOf(f.Actor) != DomNode {
		return nil, status.Error(codes.PermissionDenied, "only a node pushes events")
	}

	applied, retries := 0, 0
	for _, ev := range req.GetEvents() {
		if s.applier(f.Actor, ev) == nil {
			continue
		}
		err := s.tryEvent(ctx, f.Actor, ev, func() bool {
			retries++
			return retries <= eventRetries
		})
		switch {
		case err == nil:
			applied++
		case storeRefused(err):
			// The call fails, so that the node keeps the batch.
			s.d.log().Warn("event refused", "node", f.Actor.String(), "by", "the store", "err", err.Error())
			return nil, errEventsUnavailable
		default:
			// Refused for what it says: one bad event does not hold the
			// batch, and logs are where it goes.
			s.d.log().Warn("event refused", "node", f.Actor.String(), "by", "the event", "err", err.Error())
		}
	}

	return api.NodePushEventsResponse_builder{Applied: int32(applied)}.Build(), nil
}

// tryEvent applies an event in a transaction of its own, and runs that again
// after a pause where the store refused it, as long as `again` allows: three
// tries in all. What it answers is the store's refusal (storeRefused) or the
// event's own.
func (s Core) tryEvent(ctx context.Context, nodeId pdid.Id, ev *api.Event, again func() bool) error {
	apply := s.applier(nodeId, ev)
	if apply == nil {
		return nil
	}
	for try := 0; ; try++ {
		err := s.ownTx(ctx, func(ctx context.Context, own api.Server) error {
			if s.d.eventTried != nil {
				if err := s.d.eventTried(ctx, ev); err != nil {
					return err
				}
			}
			return apply(ctx, own)
		})
		if !storeRefused(err) || try >= len(eventPauses) || ctx.Err() != nil || !again() {
			return err
		}
		s.d.log().Info("event tried again", "node", nodeId.String(), "err", err.Error())
		select {
		case <-ctx.Done():
			return err
		case <-time.After(eventPauses[try]):
		}
	}
}

// applier is what applies an event in its transaction, or nil for an
// event of no kind this CP knows.
func (s Core) applier(nodeId pdid.Id, ev *api.Event) func(ctx context.Context, own api.Server) error {
	switch {
	case ev.GetStored() != nil:
		return func(ctx context.Context, own api.Server) error {
			return s.applyStored(ctx, own, nodeId, ev.GetStored())
		}
	case ev.GetDeleted() != nil:
		return func(ctx context.Context, own api.Server) error {
			return s.applyDeleted(ctx, own, nodeId, ev.GetDeleted())
		}
	case ev.GetMissing() != nil:
		return func(ctx context.Context, own api.Server) error {
			return s.applyMissing(ctx, own, nodeId, ev.GetMissing())
		}
	}

	return nil
}

// sinkOnNode checks that the event's sink is one the node may speak for: the
// attempt was allocated to that sink on that node, even if the sink has
// since moved (§28.3).
func (s Core) sinkOnNode(ctx context.Context, nodeId pdid.Id, sinkId []byte, at *ent.Attempt) error {
	sid, err := pdid.From(sinkId)
	if err != nil {
		return invalid("sink_id", err.Error())
	}
	if at != nil {
		if pdid.Id(at.SinkId) == sid && pdid.Id(at.NodeId) == nodeId {
			return nil
		}
	}
	row, err := s.ent(ctx).Sink.Query().Where(sink.IdEQ(sid.Uuid())).Only(ctx)
	if err != nil {
		return err
	}
	if isZero(row.NodeId) || pdid.Id(row.NodeId) != nodeId {
		return status.Errorf(codes.PermissionDenied, "sink %s is not attached to this node", sid)
	}

	return nil
}

func (s Core) applyStored(ctx context.Context, own api.Server, nodeId pdid.Id, ev *api.LaminaStored) error {
	atId, err := pdid.From(ev.GetAttemptId())
	if err != nil {
		return invalid("attempt_id", err.Error())
	}
	objId, err := pdid.From(ev.GetLaminaId())
	if err != nil {
		return invalid("lamina_id", err.Error())
	}
	now := s.d.now()

	at, err := s.ent(ctx).Attempt.Query().Where(attempt.IdEQ(atId.Uuid())).First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return err
	}
	if err := s.sinkOnNode(ctx, nodeId, ev.GetSinkId(), at); err != nil {
		return err
	}

	// The rows are held before anything is decided, in the order of
	// camera.go: the set, the source, the lamina. What is read here first is
	// only which set and source those are, which never changes for a lamina;
	// the lamina and the attempt are read again once the lamina is held, so
	// that of two nodes' events for one lamina the second sees what the first
	// did (§14).
	seen, err := s.ent(ctx).Lamina.Query().Where(lamina.IdEQ(objId.Uuid())).First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return err
	}
	rec := ev.GetRecord()
	setId, srcId := rec.GetSetId(), rec.GetSourceId()
	if seen != nil {
		setId, srcId = seen.SetId[:], seen.SourceId[:]
	}
	// The set's site as it is now: a lamina recreated and an attempt the CP
	// did not know carry it, and not the site a record said, since a set
	// placed in a site since moved every row it had (§7).
	var siteId []byte
	if len(setId) > 0 {
		if seen == nil {
			// There is no lamina's row to hold for two events that would each
			// recreate it, so they take turns at the set's.
			if err := s.lockSet(ctx, setId); err != nil && !ent.IsNotFound(err) {
				return err
			}
		}
		if siteId, err = s.heldSite(ctx, setId); err != nil && !ent.IsNotFound(err) {
			return err
		}
	}
	if len(srcId) > 0 {
		if err := s.lockRate(ctx, mustId(srcId).Uuid()); err != nil {
			return err
		}
	}
	obj, err := s.lockLamina(ctx, objId.Uuid())
	if err != nil {
		return err
	}
	at, err = s.ent(ctx).Attempt.Query().Where(attempt.IdEQ(atId.Uuid())).First(ctx)
	if err != nil && !ent.IsNotFound(err) {
		return err
	}

	// A row that was removed, or never known (a lost DB, reconciliation):
	// recreated from the record (§14, §29). Its site is the set's now: the
	// record's is the site the set had when the bytes were written.
	if obj == nil {
		if rec == nil || len(rec.GetTenantId()) == 0 || len(rec.GetSetId()) == 0 || len(rec.GetSourceId()) == 0 {
			return failed("lamina %s is unknown and the event carries no record", objId)
		}
		set, err := own.Set().Get(ctx, api.SetGetRequest_builder{Ref: api.SetRef_builder{Id: rec.GetSetId()}.Build()}.Build())
		if err != nil {
			return err
		}
		add := api.LaminaAddRequest_builder{
			Id:               objId.Bytes(),
			Tenant:           api.TenantRef_builder{Id: rec.GetTenantId()}.Build(),
			Set:              api.SetRef_builder{Id: rec.GetSetId()}.Build(),
			Source:           api.SourceRef_builder{Id: rec.GetSourceId()}.Build(),
			State:            api.LaminaState_LAMINA_STATE_PENDING,
			DateStarted:      timestamppb.New(time.UnixMilli(rec.GetDateStartedMs()).UTC()),
			DateExpired:      timestamppb.New(time.UnixMilli(rec.GetDateExpiredMs()).UTC()),
			DatesSynced:      true,
			PlacementVersion: rec.GetPlacementVersion(),
			Epoch:            placement.Epoch(rec.GetDateStartedMs()/1000, int64(epochOf(set).Seconds())),
			CaptureEpoch:     z.Ptr(rec.GetCaptureEpoch()),
		}
		add.Site = siteRefOf(siteId)
		if rec.GetDateDeletedMs() > 0 {
			add.DateDeleted = timestamppb.New(time.UnixMilli(rec.GetDateDeletedMs()).UTC())
		}
		if _, err := own.Lamina().Add(ctx, add.Build()); err != nil {
			return err
		}
		// The row as this transaction knows it; the client outside the
		// transaction cannot see it yet.
		obj = &ent.Lamina{
			Id: objId.Uuid(), TenantId: mustId(rec.GetTenantId()).Uuid(), SetId: mustId(rec.GetSetId()).Uuid(), SourceId: mustId(rec.GetSourceId()).Uuid(),
			State: int32(api.LaminaState_LAMINA_STATE_PENDING), CaptureEpoch: rec.GetCaptureEpoch(), DateStarted: add.DateStarted.AsTime(), DateExpired: add.DateExpired.AsTime(), DatesSynced: true,
		}
		if len(siteId) > 0 {
			obj.SiteId = mustId(siteId).Uuid()
		}
	}

	if rec != nil && obj.CaptureEpoch != rec.GetCaptureEpoch() {
		return failed("stored record cannot relabel a capture incarnation")
	}

	// And the attempt, when the node knows one the CP does not.
	if at == nil {
		if _, err := own.Attempt().Add(ctx, api.AttemptAddRequest_builder{
			Id:          atId.Bytes(),
			Tenant:      api.TenantRef_builder{Id: obj.TenantId[:]}.Build(),
			Site:        siteRefOf(siteId),
			Lamina:      api.LaminaRef_builder{Id: objId.Bytes()}.Build(),
			Sink:        api.SinkRef_builder{Id: ev.GetSinkId()}.Build(),
			Node:        api.NodeRef_builder{Id: nodeId.Bytes()}.Build(),
			State:       api.AttemptState_ATTEMPT_STATE_ALLOCATED,
			DateExpired: timestamppb.New(now),
			LaminaKey:   z.Ptr(ev.GetLaminaKey()),
		}.Build()); err != nil {
			return err
		}
		at = &ent.Attempt{
			Id: atId.Uuid(), TenantId: obj.TenantId, LaminaId: objId.Uuid(), SinkId: mustId(ev.GetSinkId()).Uuid(), NodeId: nodeId.Uuid(),
			State: int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED), DateExpired: now, LaminaKey: ev.GetLaminaKey(),
		}
	}

	// A complete file takes the place of a truncated one (§14, §15).
	better := obj.State == int32(api.LaminaState_LAMINA_STATE_COMMITTED) && !isZero(obj.SinkId) && obj.Incomplete && !ev.GetIncomplete()
	// The CP called the lamina LOST, and here is a file of it: the node's
	// word about its device is final (§14).
	lost := obj.State == int32(api.LaminaState_LAMINA_STATE_LOST)

	// Redelivery: nothing changes. Unless the lamina is LOST: the file the
	// CP took for missing, or a duplicate of it, is there after all. A
	// duplicate that is whole also takes the place of a truncated file that
	// brought the lamina back before it.
	stored := at.State == int32(api.AttemptState_ATTEMPT_STATE_STORED)
	duplicate := at.State == int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE)
	if (stored || duplicate) && !lost && !(duplicate && better) {
		if at.LaminaKey == ev.GetLaminaKey() {
			return nil
		}
		// Only where the file is: a row from before the column learns it.
		_, err := own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
			Ref: api.AttemptRef_builder{Id: at.Id[:]}.Build(), LaminaKey: z.Ptr(ev.GetLaminaKey()), DateUpdatedForce: z.Ptr(true),
		}.Build())

		return err
	}

	// Who wins (§14): the first stored attempt, except that a complete one
	// beats an incomplete one.
	winner := obj.State != int32(api.LaminaState_LAMINA_STATE_COMMITTED) || isZero(obj.SinkId) || better
	// What the tenant's stored bytes move by, moved once at the end.
	delta := ev.GetSize()
	if better {
		// The truncated file is no longer the lamina's: its size, which the
		// row carries, is taken away as the complete one's is added (§21.4).
		// A second application stops at the redelivery above, so this happens
		// once.
		delta -= obj.Size
	}
	if better || lost {
		// The attempt whose file was the lamina's becomes the duplicate: the
		// truncated one, or the one that went missing, which is deleted with
		// the lamina if its file turns up too.
		old, err := s.ent(ctx).Attempt.Query().
			Where(attempt.LaminaIdEQ(objId.Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_STORED)), attempt.IdNEQ(at.Id)).
			All(ctx)
		if err != nil {
			return err
		}
		for _, o := range old {
			st := api.AttemptState_ATTEMPT_STATE_DUPLICATE
			s.d.metrics().Duplicates.Add(ctx, 1)
			patch := api.AttemptPatchRequest_builder{Ref: api.AttemptRef_builder{Id: o.Id[:]}.Build(), State: &st, DateUpdatedForce: z.Ptr(true)}
			if o.LaminaKey == "" && pdid.Id(o.SinkId) == pdid.Id(obj.SinkId) {
				// From before the column, and the lamina's row, which is
				// about to name the other file, is what knows this one's.
				patch.LaminaKey = z.Ptr(obj.LaminaKey)
			}
			if _, err := own.Attempt().Patch(ctx, patch.Build()); err != nil {
				return err
			}
		}
	}
	if obj.State == int32(api.LaminaState_LAMINA_STATE_DELETING) || obj.State == int32(api.LaminaState_LAMINA_STATE_DELETED) {
		// The lamina was deleted meanwhile; this file is a duplicate GC
		// will reclaim from its xattr dates.
		winner = false
	}

	st := api.AttemptState_ATTEMPT_STATE_STORED
	if !winner {
		st = api.AttemptState_ATTEMPT_STATE_DUPLICATE
		s.d.metrics().Duplicates.Add(ctx, 1)
	}
	if _, err := own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
		Ref:              api.AttemptRef_builder{Id: at.Id[:]}.Build(),
		State:            &st,
		LaminaKey:        z.Ptr(ev.GetLaminaKey()),
		DateFinished:     timestamppb.New(now),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return err
	}
	if !winner {
		return nil
	}

	committed := now
	if ev.GetDateCommitted() != nil {
		committed = ev.GetDateCommitted().AsTime()
	}
	// The latencies of §31: the allocation to here, and the node's commit
	// to here.
	// A file told of before is not a write again.
	again := stored || duplicate
	if !again {
		s.d.metrics().WriteLatency.Record(ctx, float64(now.Sub(at.DateCreated).Microseconds())/1000)
		s.d.metrics().CommitLatency.Record(ctx, float64(now.Sub(committed).Microseconds())/1000)
	}
	if lost {
		s.d.log().Info("a lost lamina is back: the node has its file", "lamina", objId.String(), "node", nodeId.String(), "key", ev.GetLaminaKey())
	}
	patch := api.LaminaPatchRequest_builder{
		Ref:              api.LaminaRef_builder{Id: objId.Bytes()}.Build(),
		Sink:             api.SinkRef_builder{Id: ev.GetSinkId()}.Build(),
		LaminaKey:        z.Ptr(ev.GetLaminaKey()),
		State:            z.Ptr(api.LaminaState_LAMINA_STATE_COMMITTED),
		Size:             z.Ptr(ev.GetSize()),
		Incomplete:       z.Ptr(ev.GetIncomplete()),
		DateCommitted:    timestamppb.New(committed),
		DateFinishedNull: z.Ptr(true),
		DateUpdatedForce: z.Ptr(true),
	}
	if ev.GetDateStarted() != nil {
		patch.DateStarted = ev.GetDateStarted()
	}
	if ev.GetDateEnded() != nil && !ev.GetIncomplete() {
		patch.DateEnded = ev.GetDateEnded()
		patch.EndedEstimated = z.Ptr(false)
	} else {
		patch.EndedEstimated = z.Ptr(true)
	}
	if len(ev.GetChecksum()) > 0 {
		patch.Checksum = ev.GetChecksum()
	}
	// A lamina a producer skipped and a node stored after all is stored,
	// and no longer says why it was skipped.
	if obj.SkipReason != 0 {
		patch.SkipReason = z.Ptr(api.LaminaSkipReason_LAMINA_SKIP_REASON_UNSPECIFIED)
	}
	if _, err := own.Lamina().Patch(ctx, patch.Build()); err != nil {
		return err
	}

	// Other open attempts of the lamina are superseded.
	open, err := s.ent(ctx).Attempt.Query().
		Where(attempt.LaminaIdEQ(objId.Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED)), attempt.IdNEQ(at.Id)).
		All(ctx)
	if err != nil {
		return err
	}
	for _, o := range open {
		st := api.AttemptState_ATTEMPT_STATE_ABANDONED
		if _, err := own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
			Ref: api.AttemptRef_builder{Id: o.Id[:]}.Build(), State: &st, DateFinished: timestamppb.New(now), DateUpdatedForce: z.Ptr(true),
		}.Build()); err != nil {
			return err
		}
	}

	// The observed rate (§12.6) and the tenant's stored bytes (§21.4).
	if !again {
		if err := s.observe(ctx, own, obj, ev); err != nil {
			return err
		}
	}

	return s.storedBytes(ctx, map[uuid.UUID]int64{obj.TenantId: delta})
}

// observe folds a commit into the source's observed rate: an exponentially
// weighted average with a half-life of one epoch (§12.6). The average is read
// and written back, so the source is held (lockRate) since before the lamina.
func (s Core) observe(ctx context.Context, own api.Server, obj *ent.Lamina, ev *api.LaminaStored) error {
	if ev.GetDateStarted() == nil || ev.GetDateEnded() == nil || ev.GetSize() <= 0 {
		return nil
	}
	span := ev.GetDateEnded().AsTime().Sub(ev.GetDateStarted().AsTime())
	if span <= 0 {
		return nil
	}
	rate := float64(ev.GetSize()) * 8 / span.Seconds()

	src, err := own.Source().Get(ctx, api.SourceGetRequest_builder{
		Ref: api.SourceRef_builder{Id: obj.SourceId[:]}.Build(),
	}.Build())
	if err != nil {
		return err
	}
	set, err := own.Set().Get(ctx, api.SetGetRequest_builder{Ref: api.SetRef_builder{Id: obj.SetId[:]}.Build()}.Build())
	if err != nil {
		return err
	}

	now := s.d.now()
	epoch := epochOf(set)
	ob := src.GetObserved()
	recent := rate
	if ob != nil && ob.GetRecent() > 0 && ob.GetDateUpdated() != nil {
		dt := now.Sub(ob.GetDateUpdated().AsTime())
		if dt < 0 {
			dt = 0
		}
		// Weight of the old value after dt at a half-life of one epoch.
		w := 0.5
		if epoch > 0 {
			w = pow(0.5, dt.Seconds()/epoch.Seconds())
		}
		recent = w*float64(ob.GetRecent()) + (1-w)*rate
	}
	expected := recent
	if cap := src.GetProfile().GetMaxBitrate(); cap > 0 && expected > float64(cap) {
		expected = float64(cap)
	}

	_, err = own.Source().Patch(ctx, api.SourcePatchRequest_builder{
		Ref: api.SourceRef_builder{Id: src.GetId()}.Build(),
		Observed: api.ObservedRate_builder{
			Recent:      int64(recent),
			Expected:    int64(expected),
			DateUpdated: timestamppb.New(now),
		}.Build(),
		DateUpdatedForce: z.Ptr(true),
	}.Build())

	return err
}

func pow(base, exp float64) float64 {
	// A small helper so the file needs no math import for one call.
	r := 1.0
	if exp <= 0 {
		return 1
	}
	// Use the identity base^exp = e^(exp ln base) through repeated squaring
	// for integer parts and a series for the rest is overkill; math.Pow is
	// fine.
	r = mathPow(base, exp)

	return r
}

// storedBytes moves tenants' stored bytes, each by its delta (§21.4). It is
// the last a transaction writes, in the order of the tenants' ids: every
// commit of a tenant writes the one row, so it is held as briefly as can be.
//
// The database adds: a value read here and written back would drop what
// another transaction added in between, since on PostgreSQL the read holds
// nothing. The UPDATE waits for whoever holds the row and adds to what they
// left. On SQLite the transaction is alone from its BEGIN either way.
func (s Core) storedBytes(ctx context.Context, deltas map[uuid.UUID]int64) error {
	for _, id := range sortedUuids(slices.Collect(maps.Keys(deltas))) {
		delta := deltas[id]
		if delta == 0 {
			continue
		}
		n, err := s.ent(ctx).Tenant.Update().Where(tenant.IdEQ(id)).SetDateUpdated(s.d.now()).
			Modify(func(u *sql.UpdateBuilder) {
				// Never below zero.
				u.Set(tenant.FieldStoredBytes, sql.ExprFunc(func(b *sql.Builder) {
					b.S("CASE WHEN ").Ident(tenant.FieldStoredBytes).S(" + ").Arg(delta).S(" < 0 THEN 0 ELSE ").
						Ident(tenant.FieldStoredBytes).S(" + ").Arg(delta).S(" END")
				}))
			}).Save(ctx)
		if err != nil {
			return err
		}
		if n == 0 {
			return status.Error(codes.NotFound, "Tenant not found")
		}
		if err := s.storedRecorded(ctx, id); err != nil {
			return err
		}
	}

	return nil
}

// storedRecorded tells the recorders of storedBytes' write, which is made
// below the generated server, as a patch of the tenant is told (§26.5).
func (s Core) storedRecorded(ctx context.Context, id uuid.UUID) error {
	if s.d.Recorder == nil {
		return nil
	}
	after, err := s.own(ctx).Tenant().Get(ctx, api.TenantGetRequest_builder{Ref: tenantRef(pdid.Id(id))}.Build())
	if err != nil {
		return err
	}
	doc, err := audit.Created(api.Tenant_builder{StoredBytes: after.GetStoredBytes()}.Build())
	if err != nil {
		return status.Errorf(codes.Internal, "the trail of a tenant's stored bytes: %s", err)
	}
	method, ok := grpc.Method(ctx)
	if !ok {
		method = api.TenantService_Patch_FullMethodName
	}

	return s.d.Recorder.Record(ctx, bare.Server{Store: bare.Store{Db: s.ent(ctx)}}, bare.Change{
		Method: method, By: api.TenantService_Patch_FullMethodName, Entity: "shale.Tenant", Key: id, Patch: doc, Value: after,
	})
}

// applyDeleted confirms a deletion: the lamina at that location is DELETED,
// or a duplicate's file is forgotten (§21.2).
func (s Core) applyDeleted(ctx context.Context, own api.Server, nodeId pdid.Id, ev *api.LaminaDeleted) error {
	if err := s.sinkOnNode(ctx, nodeId, ev.GetSinkId(), nil); err != nil {
		return err
	}
	sid := mustId(ev.GetSinkId())
	now := s.d.now()

	obj, err := s.lockLaminaAt(ctx, sid.Uuid(), ev.GetLaminaKey())
	if err != nil {
		return err
	}
	if obj == nil {
		// A duplicate's or an orphan's file: nothing in the index changes,
		// and no bytes move. A duplicate that never won was never counted,
		// and one that had won was taken away when the file that replaced
		// it was stored (§21.4).
		return s.duplicateGone(ctx, own, ev.GetAttemptId())
	}
	if obj.State == int32(api.LaminaState_LAMINA_STATE_DELETED) {
		return nil
	}

	when := now
	if ev.GetDateDeleted() != nil {
		when = ev.GetDateDeleted().AsTime()
	}
	if _, err := own.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
		Ref:              api.LaminaRef_builder{Id: obj.Id[:]}.Build(),
		State:            z.Ptr(api.LaminaState_LAMINA_STATE_DELETED),
		DateFinished:     timestamppb.New(when),
		DateUpdatedForce: z.Ptr(true),
	}.Build()); err != nil {
		return err
	}
	// Only a file that still counts is taken away: a LOST lamina's was
	// taken away when it was lost.
	if obj.State != int32(api.LaminaState_LAMINA_STATE_COMMITTED) && obj.State != int32(api.LaminaState_LAMINA_STATE_DELETING) {
		return nil
	}

	return s.storedBytes(ctx, map[uuid.UUID]int64{obj.TenantId: -obj.Size})
}

// lockAttempt holds an attempt's lamina and answers the attempt as it is
// then; nil when it is gone.
func (s Core) lockAttempt(ctx context.Context, id uuid.UUID) (*ent.Attempt, error) {
	at, err := s.ent(ctx).Attempt.Query().Where(attempt.IdEQ(id)).First(ctx)
	if err == nil {
		if _, err = s.lockLamina(ctx, at.LaminaId); err == nil {
			at, err = s.ent(ctx).Attempt.Query().Where(attempt.IdEQ(id)).First(ctx)
		}
	}
	if ent.IsNotFound(err) {
		return nil, nil
	}

	return at, err
}

// duplicateGoneReason is what a duplicate whose file is deleted says.
const duplicateGoneReason = "duplicate; its file is deleted"

// duplicateGone is a duplicate's file confirmed gone: the attempt is over,
// so it is not among the files the leader still has to have deleted. Should
// a file of it turn up after all, its stored event is a late one as any
// (§14).
func (s Core) duplicateGone(ctx context.Context, own api.Server, id []byte) error {
	if len(id) == 0 {
		return nil
	}
	at, err := s.lockAttempt(ctx, mustId(id).Uuid())
	if err != nil || at == nil || at.State != int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE) {
		return err
	}
	st := api.AttemptState_ATTEMPT_STATE_ABANDONED
	_, err = own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
		Ref: api.AttemptRef_builder{Id: at.Id[:]}.Build(), State: &st, FailureReason: z.Ptr(duplicateGoneReason),
		DateFinished: timestamppb.New(s.d.now()), DateUpdatedForce: z.Ptr(true),
	}.Build())

	return err
}

// applyMissing marks a lamina lost, or confirms a deletion in progress
// (§14).
func (s Core) applyMissing(ctx context.Context, own api.Server, nodeId pdid.Id, ev *api.LaminaMissing) error {
	if err := s.sinkOnNode(ctx, nodeId, ev.GetSinkId(), nil); err != nil {
		return err
	}
	sid := mustId(ev.GetSinkId())

	obj, err := s.lockLaminaAt(ctx, sid.Uuid(), ev.GetLaminaKey())
	if err != nil {
		return err
	}
	if obj == nil {
		// An abandoned buffered upload the node removed: the attempt fails.
		if len(ev.GetAttemptId()) > 0 {
			at, err := s.lockAttempt(ctx, mustId(ev.GetAttemptId()).Uuid())
			if err != nil {
				return err
			}
			if at != nil && at.State == int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED) {
				st := api.AttemptState_ATTEMPT_STATE_FAILED
				reason := ev.GetReason().String()
				_, err = own.Attempt().Patch(ctx, api.AttemptPatchRequest_builder{
					Ref: api.AttemptRef_builder{Id: at.Id[:]}.Build(), State: &st, FailureReason: &reason,
					DateFinished: timestamppb.New(s.d.now()), DateUpdatedForce: z.Ptr(true),
				}.Build())

				return err
			}
		}

		return nil
	}

	now := s.d.now()
	switch api.LaminaState(obj.State) {
	case api.LaminaState_LAMINA_STATE_DELETING:
		if _, err := own.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
			Ref: api.LaminaRef_builder{Id: obj.Id[:]}.Build(), State: z.Ptr(api.LaminaState_LAMINA_STATE_DELETED),
			DateFinished: timestamppb.New(now), DateUpdatedForce: z.Ptr(true),
		}.Build()); err != nil {
			return err
		}

		return s.storedBytes(ctx, map[uuid.UUID]int64{obj.TenantId: -obj.Size})
	case api.LaminaState_LAMINA_STATE_COMMITTED:
		if _, err := own.Lamina().Patch(ctx, api.LaminaPatchRequest_builder{
			Ref: api.LaminaRef_builder{Id: obj.Id[:]}.Build(), State: z.Ptr(api.LaminaState_LAMINA_STATE_LOST),
			DateFinished: timestamppb.New(now), DateUpdatedForce: z.Ptr(true),
		}.Build()); err != nil {
			return err
		}
		s.d.metrics().Lost.Add(ctx, 1)

		return s.storedBytes(ctx, map[uuid.UUID]int64{obj.TenantId: -obj.Size})
	}

	return nil
}
