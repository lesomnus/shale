package core

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/lesomnus/z"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/ent/predicate"
	"github.com/lesomnus/shale/internal/ent/sink"
	"github.com/lesomnus/shale/internal/placement"
)

// The allocation engine (§12.1): one lamina per segment, a ranked list of
// candidates each with its own attempt and token, idempotent per segment.
// A slot usually holds one segment; a camera that stops and comes back
// within the slot starts another (§15), which gets a lamina of its own.

// slot is the segment a data time falls in, with the staggered phase of §12.2:
//
//	phase(camera) = (hash(set) + ordinal × D / set_size) mod D
func slotOf(t time.Time, setId []byte, ordinal, setSize int, d time.Duration) time.Time {
	if d <= 0 {
		d = time.Minute
	}
	if setSize <= 0 {
		setSize = 1
	}

	phase := Phase(setId, ordinal, setSize, d)
	base := t.Add(-phase).Truncate(d)

	return base.Add(phase)
}

// segmentAfter says whether a segment that begins at `started` comes after
// a stored lamina of its slot: after the lamina's end, or, for a lamina
// with no end (incomplete, lost), more than the slack after its start.
func segmentAfter(o *ent.Lamina, started time.Time, slack time.Duration) bool {
	if o.DateEnded != nil {
		return !started.Before(*o.DateEnded)
	}

	return started.After(o.DateStarted.Add(slack))
}

// Phase is the segment phase of a member, for producers that cut segments
// the same way the CP expects them (§12.2).
func Phase(setId []byte, ordinal, setSize int, d time.Duration) time.Duration {
	if d <= 0 || setSize <= 0 {
		return 0
	}
	h := xxhash.Sum64(setId)
	phase := (time.Duration(h%uint64(d)) + time.Duration(ordinal)*d/time.Duration(setSize)) % d

	// Whole milliseconds: every date Shale stores is one (§23.1), and a
	// database keeps microseconds at best.
	return phase.Truncate(time.Millisecond)
}

// context of one allocation: everything read once per call.
type allocCtx struct {
	set     *api.Set
	members []*api.Source
	bounds  Bounds
	placeV  int64
	address *api.AddressParams
	cluster placement.Cluster
	nodes   map[pdid.Id]*ent.Node
	sinks   map[pdid.Id]*ent.Sink
	// why says, per sink, what keeps it out of placement.
	why    map[pdid.Id]string
	caller string
	now    time.Time
	// resend says the call is about a segment the caller holds, by its own
	// start, and not about a slot ahead: it may be given attempts for a
	// lamina a node closed without the segment's tail (replaceable).
	resend bool
	// lamina is the one the call is about, when it names it: the segment
	// was given it before. Nil leaves it to the segment's start.
	lamina pdid.Id
	// ahead says the call is the look-ahead (SetService.Allocate).
	ahead bool
	// since is when the caller's process began, by the CP's clock; zero when
	// it does not say (startedAt).
	since time.Time
}

// startedAt is when a producer's process that has run for uptimeMs began, by
// the CP's clock, and no earlier: the call's own time is counted in.
func (a *allocCtx) startedAt(uptimeMs int64) {
	if uptimeMs > 0 {
		a.since = a.now.Add(-time.Duration(uptimeMs) * time.Millisecond)
	}
}

// anothers says whether a PENDING lamina may hold what the process before the
// caller's recorded: it was made before that began, for a segment that had
// begun by then or was about to.
func (a *allocCtx) anothers(o *ent.Lamina, slack time.Duration) bool {
	return !a.since.IsZero() && o.State == int32(api.LaminaState_LAMINA_STATE_PENDING) &&
		o.DateCreated.Before(a.since) && o.DateStarted.Before(a.since.Add(slack))
}

// replaceable says whether a lamina still takes a segment: PENDING, or
// COMMITTED with a truncated file a node finalized (§15), which a complete
// one replaces (§14). A complete lamina never does.
func replaceable(state api.LaminaState, incomplete bool) bool {
	return state == api.LaminaState_LAMINA_STATE_PENDING || state == api.LaminaState_LAMINA_STATE_COMMITTED && incomplete
}

func (s Core) allocCtx(ctx context.Context, set *api.Set) (*allocCtx, error) {
	b, place, placeV, address, err := s.policies(ctx)
	if err != nil {
		return nil, err
	}

	members, err := s.members(ctx, set.GetId())
	if err != nil {
		return nil, err
	}

	a := &allocCtx{set: set, members: members, bounds: b, placeV: placeV, address: address, now: s.d.now()}
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		if host, _, err := net.SplitHostPort(p.Addr.String()); err == nil {
			a.caller = host
		}
	}

	if err := s.snapshot(ctx, a, place); err != nil {
		return nil, err
	}

	return a, nil
}

// snapshot reads every sink with its device and node and decides
// eligibility (D7).
func (s Core) snapshot(ctx context.Context, a *allocCtx, place *api.PlacementParams) error {
	sinks, err := s.ent(ctx).Sink.Query().
		Where(sink.DateErasedIsNil()).
		WithDevice().
		WithNode().
		All(ctx)
	if err != nil {
		return err
	}

	a.nodes = map[pdid.Id]*ent.Node{}
	a.sinks = map[pdid.Id]*ent.Sink{}
	a.why = map[pdid.Id]string{}
	clamp := maxSinkCapacity(place)
	downAfter := s.d.nodeDownAfter()

	for _, v := range sinks {
		n, d := v.Edges.Node, v.Edges.Device
		if n == nil || d == nil {
			continue
		}

		id := pdid.Id(v.Id)
		a.sinks[id] = v
		a.nodes[pdid.Id(n.Id)] = n

		weight := float64(v.Capacity)
		if v.Capacity > clamp {
			weight = float64(clamp)
		}
		eligible := true
		switch {
		case n.State != int32(api.HostState_HOST_STATE_ADOPTED), n.DateErased != nil:
			eligible, a.why[id] = false, "its node is not adopted"
		case n.DateSeen == nil || a.now.Sub(*n.DateSeen) > downAfter:
			eligible, a.why[id] = false, "its node is down"
		case d.Health == int32(api.DeviceHealth_DEVICE_HEALTH_QUARANTINED),
			d.Health == int32(api.DeviceHealth_DEVICE_HEALTH_RETIRED),
			d.Health == int32(api.DeviceHealth_DEVICE_HEALTH_DEAD),
			d.DateErased != nil:
			eligible, a.why[id] = false, "its device is "+api.DeviceHealth(d.Health).String()
		case v.Attachment != int32(api.SinkAttachment_SINK_ATTACHMENT_ATTACHED):
			eligible, a.why[id] = false, "it is "+api.SinkAttachment(v.Attachment).String()
		case !v.AcceptWrites:
			eligible, a.why[id] = false, "it takes no writes"
		case v.Pressure == int32(api.Pressure_PRESSURE_CRITICAL):
			eligible, a.why[id] = false, "it is at CRITICAL pressure"
		case v.Capabilities != nil && !v.Capabilities.GetXattr():
			eligible, a.why[id] = false, "its filesystem has no xattrs"
		}
		if d.Health == int32(api.DeviceHealth_DEVICE_HEALTH_SUSPECT) {
			weight *= 0.5
		}
		// A new device ramps in at a quarter weight for its first month when
		// the policy says so (D6), so a fresh HDD does not take a burst of
		// the cluster's writes at once.
		if place.GetNewDeviceRamp() && a.now.Sub(d.DateCreated) < 30*24*time.Hour {
			weight *= 0.25
		}
		// A device on probation after a release runs at half weight (§27).
		if q := d.Quarantine; q != nil && q.GetDateProbationEnded() != nil && a.now.Before(q.GetDateProbationEnded().AsTime()) {
			weight *= 0.5
		}
		// The node's own score, from what producers reported (§27).
		switch ns := nodeScore(n, a.now); {
		case ns >= ScoreQuarantine:
			eligible, a.why[id] = false, fmt.Sprintf("its node's failure score is %.1f", ns)
		case ns >= ScoreSuspect:
			weight *= 0.5
		}
		// The capacity forecast (§11.1): a sink that would fill before GC
		// could make room sits this epoch out.
		if eligible && !s.forecastOk(ctx, a, v, place) {
			eligible, a.why[id] = false, forecastWhy
		}

		a.cluster.Sinks = append(a.cluster.Sinks, placement.Sink{
			Id:       id,
			Device:   pdid.Id(d.Id),
			Node:     pdid.Id(n.Id),
			Weight:   weight,
			Eligible: eligible,
		})
	}

	// The forecast keeps a sink that would fill this epoch from taking
	// more, so the others have room to spread over (§11.1). When it would
	// keep every sink out, there is nothing to spread over and stopping the
	// writes protects no footage: those sinks take writes anyway, and
	// pressure decides from there.
	if readmitForecast(a.cluster.Sinks, a.why) && s.d.warnReadmit(a.now) {
		s.d.log().Warn("the forecast excludes every sink; writing anyway, pressure decides", "sinks", len(a.cluster.Sinks))
	}

	return nil
}

// forecastWhy is the reason a sink the forecast excluded carries.
const forecastWhy = "the forecast says it would fill this epoch"

// readmitForecast makes the sinks the forecast alone excluded eligible
// again when no sink is eligible at all, and says whether it did.
func readmitForecast(sinks []placement.Sink, why map[pdid.Id]string) bool {
	var byForecast []int
	for i, v := range sinks {
		if v.Eligible {
			return false
		}
		if why[v.Id] == forecastWhy {
			byForecast = append(byForecast, i)
		}
	}
	if len(byForecast) == 0 {
		return false
	}
	for _, i := range byForecast {
		sinks[i].Eligible = true
		delete(why, sinks[i].Id)
	}

	return true
}

// forecastOk is the capacity forecast of §11.1 for one sink and the
// current epoch, decided once per epoch: what the sink took in over the
// last epoch is what it is about to take in, and what it can reclaim is
// its free space plus what expires before the epoch ends.
func (s Core) forecastOk(ctx context.Context, a *allocCtx, v *ent.Sink, place *api.PlacementParams) bool {
	epoch := epochOf(a.set)
	if epoch <= 0 {
		epoch = DefaultEpoch
	}
	start := a.now.Truncate(epoch)
	key := forecastKey{sink: pdid.Id(v.Id), epoch: start.Unix()}
	s.d.forecastMu.Lock()
	if s.d.forecast == nil {
		s.d.forecast = map[forecastKey]bool{}
	}
	ok, seen := s.d.forecast[key]
	s.d.forecastMu.Unlock()
	if seen {
		return ok
	}

	incoming, err := s.ent(ctx).Lamina.Query().
		Where(lamina.SinkIdEQ(v.Id), lamina.DateCommittedGT(a.now.Add(-epoch))).
		Aggregate(ent.Sum(lamina.FieldSize)).
		Int(ctx)
	if err != nil {
		return true
	}
	expiring, err := s.ent(ctx).Lamina.Query().
		Where(lamina.SinkIdEQ(v.Id), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_COMMITTED)), lamina.DateExpiredLT(start.Add(epoch))).
		Aggregate(ent.Sum(lamina.FieldSize)).
		Int(ctx)
	if err != nil {
		return true
	}
	reclaimable := float64(v.Free + int64(expiring))
	ok = reclaimable >= float64(incoming)*forecastMargin(place)
	if !ok {
		s.d.log().Warn("sink sits this epoch out: it would fill before GC could make room", "sink", v.Alias,
			"incoming", incoming, "reclaimable", int64(reclaimable), "margin", forecastMargin(place))
	}
	s.d.forecastMu.Lock()
	// The map is small: one entry per sink per epoch, pruned as epochs pass.
	for k := range s.d.forecast {
		if k.epoch < start.Unix() {
			delete(s.d.forecast, k)
		}
	}
	s.d.forecast[key] = ok
	s.d.forecastMu.Unlock()

	return ok
}

// LaminaKey is the path of a lamina within its sink (§23.2). It is made
// once, with the attempt, whose row keeps it: the lamina's date_started moves
// when its file is stored, so a key made again would name another file. Any
// other use is through attemptKey.
func LaminaKey(started time.Time, lamina, attempt pdid.Id) string {
	t := started.UTC()

	return fmt.Sprintf("laminae/%04d/%02d/%02d/%02d/%s.%s", t.Year(), int(t.Month()), t.Day(), t.Hour(), lamina, attempt)
}

// attemptKey is the key of an attempt of a lamina whose date_started has not
// moved since the attempt was made, which is so of every open attempt: its
// row's, or, for a row from before the column, what the old control plane
// made of that date.
func attemptKey(a *ent.Attempt, o *ent.Lamina) string {
	if a.LaminaKey != "" {
		return a.LaminaKey
	}

	return LaminaKey(o.DateStarted, pdid.Id(o.Id), pdid.Id(a.Id))
}

// duplicateKeys are the keys a duplicate's file may be at: the one its row
// has, which a stored event wrote. A row from before the column has none,
// and the date its key was made of, the slot's start or the segment's, is
// gone: the commit moved the lamina's to the segment's. Then they are every
// hour the slot can have begun in, `segment` being the longest a segment of
// the set lasts. Each names the attempt, so none is another's file.
func duplicateKeys(a *ent.Attempt, o *ent.Lamina, segment time.Duration) []string {
	if a.LaminaKey != "" {
		return []string{a.LaminaKey}
	}
	const slack = MaxKeyframeMs*int64(time.Millisecond) + int64(EncoderBurst)
	var out []string
	last := o.DateStarted.Add(time.Duration(slack)).UTC().Truncate(time.Hour)
	for t := o.DateStarted.Add(-segment - time.Duration(slack)).UTC().Truncate(time.Hour); !t.After(last); t = t.Add(time.Hour) {
		out = append(out, LaminaKey(t, pdid.Id(o.Id), pdid.Id(a.Id)))
	}

	return out
}

// allocateSlot is one allocation: idempotent per (source, segment). `after`
// is the lamina of the segment the producer says ended before this one,
// or Nil. The look-ahead is answered nil for a slot it has nothing to offer
// of: one that began a while ago.
//
// The rows it writes carry the set's site as the transaction reads it now
// and holds it (heldSite), not as the set was read before the transaction:
// a set placed in a site meanwhile is placed with what it records (§7).
func (s Core) allocateSlot(ctx context.Context, next api.Server, a *allocCtx, src *api.Source, started time.Time, after pdid.Id, actor pdid.Id, tenant pdid.Id, captureEpoch string, prefetch bool) (*api.Allocation, error) {
	siteId, err := s.heldSite(ctx, a.set.GetId())
	if err != nil {
		return nil, err
	}
	prof := segmentOf(src, a.set, a.bounds)
	frozen, epochValue, managed, err := New(next, s.d).cameraAllocationProfile(ctx, src, captureEpoch, started, prefetch, actor, tenant)
	if err != nil {
		return nil, err
	}
	if managed {
		if frozen == nil {
			return nil, failed("managed source is waiting for a starting ticket")
		}
		prof = frozen
		captureEpoch = epochValue
	}
	if prof == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "source %s has no max_bitrate; negotiate first", src.GetAlias())
	}
	link := linkOf(a.set, a.bounds)
	epoch := epochOf(a.set)
	duration := time.Duration(prof.GetDurationSeconds()) * time.Second

	// The time window (§10, §12.1).
	expire, del, none := retentionOf(a.set)
	horizon := time.Duration(link.GetAllocationHorizonSeconds()) * time.Second
	if started.After(a.now.Add(horizon + a.bounds.ClockTolerance)) {
		return nil, status.Errorf(codes.InvalidArgument, "date_started %s is further in the future than the horizon allows", started.Format(time.RFC3339))
	}
	if started.Before(a.now.Add(-expire)) {
		return nil, status.Errorf(codes.InvalidArgument, "date_started %s is older than the set's retention", started.Format(time.RFC3339))
	}

	// The slot's laminae: date_started is the slot at allocation and the
	// data time once stored, so the lookup is by the slot's span. A slot
	// holds one lamina per segment (§12.1, §15): `started` belongs to the
	// last lamina that began no later than it, with a keyframe interval and
	// an encoder burst of slack, since the slot's first lamina is allocated
	// at the slot's start and stored at its first keyframe.
	srcId := mustId(src.GetId())
	slotStart := slotOf(started, a.set.GetId(), int(src.GetOrdinal()), len(a.members), duration)
	inSlot, err := s.ent(ctx).Lamina.Query().
		Where(lamina.SourceIdEQ(srcId.Uuid()), lamina.CaptureEpochEQ(captureEpoch), lamina.DateStartedGTE(slotStart.UTC()), lamina.DateStartedLT(slotStart.UTC().Add(duration))).
		// The id breaks a tie: a slot's next segment can begin at the same
		// date_started (`after`), and the last one made is the slot's last.
		Order(ent.Asc(lamina.FieldDateStarted), ent.Asc(lamina.FieldId)).
		WithSink().
		All(ctx)
	if err != nil {
		return nil, err
	}
	slack := time.Duration(prof.GetKeyframeIntervalMs())*time.Millisecond + EncoderBurst
	var existing *ent.Lamina
	for _, o := range inSlot {
		if !o.DateStarted.After(started.Add(slack)) {
			existing = o
		}
	}
	if a.ahead && a.now.After(slotStart.Add(slack)) && (existing == nil || existing.State == int32(api.LaminaState_LAMINA_STATE_PENDING)) {
		// The slot's first segment is under way or was missed, and a segment
		// that begins now asks for its own. The slot's PENDING lamina may
		// hold what the producer sent before it restarted, which the next
		// segment is not to replace (§15).
		return nil, nil
	}
	if a.ahead && existing != nil && a.anothers(existing, slack) {
		// Likewise, however lately the slot began.
		return nil, nil
	}
	named := false
	if a.lamina != pdid.Nil {
		o, err := s.ent(ctx).Lamina.Query().Where(lamina.IdEQ(a.lamina.Uuid()), lamina.SourceIdEQ(srcId.Uuid()), lamina.CaptureEpochEQ(captureEpoch)).WithSink().First(ctx)
		if err != nil && !ent.IsNotFound(err) {
			return nil, err
		}
		if err == nil && (o.State == int32(api.LaminaState_LAMINA_STATE_PENDING) || o.State == int32(api.LaminaState_LAMINA_STATE_COMMITTED)) {
			existing, named = o, true
		}
	}
	truncated := existing != nil && existing.State == int32(api.LaminaState_LAMINA_STATE_COMMITTED) && existing.Incomplete
	if !named && a.resend && truncated && started.After(existing.DateStarted.Add(time.Millisecond)) {
		// Only the very segment a node has truncated takes its place, and
		// its start is known to the millisecond. One that starts later is
		// what a producer that restarted records next, and is not to put
		// away the footage before it.
		existing, truncated = nil, false
	}
	if !named && a.resend && existing != nil && existing.State == int32(api.LaminaState_LAMINA_STATE_PENDING) && started.After(existing.DateStarted.Add(slack)) {
		// The slot's lamina is of a segment that began earlier than this
		// one's first keyframe can explain: what a producer that restarted
		// sent of it stays, and this one gets a lamina of its own (§15).
		existing = nil
	}
	if !named && a.resend && existing != nil && a.anothers(existing, slack) {
		// The same of a restart too soon for the starts to tell. The node that
		// has those bytes may not be there to say so (§12.5).
		existing = nil
	}
	if !named && existing != nil && existing.State != int32(api.LaminaState_LAMINA_STATE_PENDING) && segmentAfter(existing, started, slack) {
		// The slot's stored lamina ended before this segment began: the
		// camera stopped and came back within the slot (§15), and the
		// segment that follows gets a lamina of its own.
		existing = nil
	}
	if existing != nil && after != pdid.Nil && pdid.Id(existing.Id) == after {
		// The producer says that lamina was the segment before this one
		// and the camera ended it; its commit may still be on its way, so
		// its state does not decide. The next segment gets its own.
		existing = nil
	}

	ttl := s.d.allocationTTL(link, prof)
	expires := a.now.Add(ttl)
	// The segment's start as the lamina's row keeps it, and as the answer
	// gives it: the producer's own time, at the microsecond. The slot's
	// lookup above is a range and takes it as it came.
	kept := written(started)

	var (
		objId    pdid.Id
		attempts []cand
	)
	if existing != nil {
		objId = pdid.Id(existing.Id)
		if existing.State != int32(api.LaminaState_LAMINA_STATE_PENDING) && !(a.resend && truncated) {
			// Already committed, lost, or deleted: the same lamina, with
			// nothing to upload to. One a node truncated is uploaded again
			// by who still holds the segment (§15).
			return api.Allocation_builder{
				LaminaId:       objId.Bytes(),
				CaptureEpoch:   captureEpoch,
				SourceId:       src.GetId(),
				Ordinal:        src.GetOrdinal(),
				DateStarted:    timestamppb.New(kept),
				ProfileVersion: a.set.GetProfileVersion(),
				DateExpired:    timestamppb.New(a.now),
				Profile:        prof,
				Link:           link,
				LaminaKey:      existing.LaminaKey,
			}.Build(), nil
		}

		// Unexpired attempts are answered again, with fresh tokens.
		open, err := s.ent(ctx).Attempt.Query().
			Where(attempt.LaminaIdEQ(existing.Id), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED)), attempt.DateExpiredGT(a.now)).
			Order(ent.Asc(attempt.FieldRank)).
			All(ctx)
		if err != nil {
			return nil, err
		}
		for _, v := range open {
			attempts = append(attempts, cand{id: pdid.Id(v.Id), sink: pdid.Id(v.SinkId), node: pdid.Id(v.NodeId), key: attemptKey(v, existing), expires: v.DateExpired})
		}
	}

	if len(attempts) == 0 {
		if existing == nil {
			// Open attempts per source are capped (§12.1): the cap is on
			// new laminae. A lamina already allocated whose attempts all
			// failed gets fresh ones regardless, so a segment being retried
			// is never held back by the allocations ahead of it (§16).
			if err := s.capOpenAttempts(ctx, a, src, started, openAttemptCap(a.bounds, horizon, duration), slack); err != nil {
				return nil, err
			}
		}

		s.d.metrics().Allocations.Add(ctx, 1)
		ranked := placement.Rank(a.cluster, placement.Key{Set: mustId(a.set.GetId()), Epoch: placement.Epoch(started.Unix(), int64(epoch.Seconds())), Version: a.placeV},
			placement.Member{Source: srcId, Ordinal: int(src.GetOrdinal())}, spreadOf(a.set))
		if len(ranked) == 0 {
			var why []string
			for id, w := range a.why {
				why = append(why, a.sinks[id].Alias+": "+w)
			}
			s.d.log().Warn("no sink can take the write", "sinks", len(a.cluster.Sinks), "why", strings.Join(why, "; "))

			return nil, status.Error(codes.Unavailable, "no sink can take the write")
		}
		if len(ranked) > Candidates {
			ranked = ranked[:Candidates]
		}

		if existing == nil {
			objId = pdid.New(DomLamina)
			add := api.LaminaAddRequest_builder{
				Id:               objId.Bytes(),
				Tenant:           tenantRef(tenant),
				Site:             siteRefOf(siteId),
				Set:              api.SetRef_builder{Id: a.set.GetId()}.Build(),
				Source:           api.SourceRef_builder{Id: src.GetId()}.Build(),
				State:            api.LaminaState_LAMINA_STATE_PENDING,
				DateStarted:      timestamppb.New(kept),
				DateExpired:      timestamppb.New(kept.Add(expire)),
				DatesSynced:      true,
				PlacementVersion: a.placeV,
				Epoch:            placement.Epoch(started.Unix(), int64(epoch.Seconds())),
				CaptureEpoch:     z.Ptr(captureEpoch),
			}
			if !none {
				add.DateDeleted = timestamppb.New(kept.Add(del))
			}
			if _, err := next.Lamina().Add(ctx, add.Build()); err != nil {
				return nil, err
			}
		}

		for i, target := range ranked {
			at := pdid.New(DomAttempt)
			k := LaminaKey(started, objId, at)
			_, err := next.Attempt().Add(ctx, api.AttemptAddRequest_builder{
				Id:          at.Bytes(),
				Tenant:      tenantRef(tenant),
				Site:        siteRefOf(siteId),
				Lamina:      api.LaminaRef_builder{Id: objId.Bytes()}.Build(),
				Sink:        api.SinkRef_builder{Id: target.Id.Bytes()}.Build(),
				Node:        api.NodeRef_builder{Id: target.Node.Bytes()}.Build(),
				State:       api.AttemptState_ATTEMPT_STATE_ALLOCATED,
				DateExpired: timestamppb.New(expires),
				Rank:        int32(i),
				LaminaKey:   z.Ptr(k),
			}.Build())
			if err != nil {
				return nil, err
			}
			attempts = append(attempts, cand{id: at, sink: target.Id, node: target.Node, key: k, expires: expires})
		}
	}

	// Tokens and endpoints for every candidate (§33.2).
	maxLen := MaxLength(prof)
	var expiredMs, deletedMs int64
	expiredMs = started.Add(expire).UnixMilli()
	if !none {
		deletedMs = started.Add(del).UnixMilli()
	}
	if existing != nil && truncated {
		// The file that replaces a stored one keeps the dates the lamina
		// has by now, rescheduled or not (§20.3).
		expiredMs, deletedMs = existing.DateExpired.UnixMilli(), 0
		if existing.DateDeleted != nil {
			deletedMs = existing.DateDeleted.UnixMilli()
		}
	}

	var cands []*api.Candidate
	var key string
	for _, at := range attempts {
		atId, sinkId, nodeId := at.id, at.sink, at.node
		k := at.key
		if key == "" {
			key = k
		}

		record := api.LaminaRecord_builder{
			FormatVersion:         1,
			CaptureEpoch:          captureEpoch,
			TenantId:              tenant.Bytes(),
			SiteId:                siteId,
			SetId:                 a.set.GetId(),
			SourceId:              src.GetId(),
			LaminaId:              objId.Bytes(),
			AttemptId:             atId.Bytes(),
			DateStartedMs:         started.UnixMilli(),
			Mode:                  link.GetMode(),
			AbandonTimeoutSeconds: link.GetAbandonTimeoutSeconds(),
			DateExpiredMs:         expiredMs,
			DateDeletedMs:         deletedMs,
			PlacementVersion:      a.placeV,
			Crc32C:                a.set.GetChecksum(),
		}.Build()

		tok, err := s.d.Keys.Sign(ctx, api.TokenClaims_builder{
			Exp:                   timestamppb.New(at.expires),
			Iat:                   timestamppb.New(a.now),
			Aud:                   nodeId.Bytes(),
			Op:                    api.TokenOp_TOKEN_OP_PUT,
			SinkId:                sinkId.Bytes(),
			LaminaKey:             k,
			AttemptId:             atId.Bytes(),
			Record:                record,
			MaxLength:             maxLen,
			Mode:                  link.GetMode(),
			IdleTimeoutSeconds:    link.GetIdleTimeoutSeconds(),
			AbandonTimeoutSeconds: link.GetAbandonTimeoutSeconds(),
			Actor:                 actor.Bytes(),
			ActorTenant:           tenant.Bytes(),
		}.Build())
		if err != nil {
			return nil, err
		}

		n := a.nodes[nodeId]
		cands = append(cands, api.Candidate_builder{
			AttemptId: atId.Bytes(),
			SinkId:    sinkId.Bytes(),
			NodeId:    nodeId.Bytes(),
			Endpoints: s.endpoints(n, a.caller, a.address),
			Token:     tok,
			LaminaKey: k,
		}.Build())
	}

	// The size hint for a live upload: the expected rate × duration × 1.2,
	// capped at max_length (§12.2).
	rate := src.GetObserved().GetExpected()
	if rate <= 0 {
		rate = prof.GetMaxBitrate()
	}
	hint := int64(math.Ceil(float64(rate) / 8 * float64(prof.GetDurationSeconds()) * SizeHintFactor))
	if hint > maxLen {
		hint = maxLen
	}

	exp := timestamppb.New(a.now)
	if len(attempts) > 0 {
		exp = timestamppb.New(attempts[0].expires)
	}

	return api.Allocation_builder{
		LaminaId:       objId.Bytes(),
		CaptureEpoch:   captureEpoch,
		SourceId:       src.GetId(),
		Ordinal:        src.GetOrdinal(),
		DateStarted:    timestamppb.New(kept),
		ProfileVersion: a.set.GetProfileVersion(),
		Candidates:     cands,
		DateExpired:    exp,
		MaxLength:      maxLen,
		SizeHint:       hint,
		LaminaKey:      key,
		Profile:        prof,
		Link:           link,
	}.Build(), nil
}

// cand is one candidate as allocation signs it.
type cand struct {
	id, sink, node pdid.Id
	key            string
	expires        time.Time
}

// openAttemptCap is §12.1's cap on a source's open attempts: the policy's
// max_open_attempts, raised to what the source's look-ahead needs, so the
// horizon fits whatever the segment duration. That is Candidates attempts
// for each slot up to the horizon, the one being recorded among them
// (⌈horizon ÷ duration⌉ + 1), and for the one before it, still uploading.
func openAttemptCap(b Bounds, horizon, duration time.Duration) int {
	n := b.MaxOpenAttempts
	if duration > 0 && horizon > 0 {
		slots := int((horizon+duration-1)/duration) + 2
		n = max(n, Candidates*slots)
	}

	return n
}

// capOpenAttempts refuses a new lamina for a segment beginning at
// `started` once the source holds `limit` open attempts (§12.1).
//
// Look-ahead may not crowd out a segment that exists. A slot still ahead
// counts every open attempt, so the look-ahead takes what is left. A slot
// that has begun, by the CP's clock with `slack` for a producer's clock a
// little ahead, counts only the open attempts of laminae that have begun
// too, against twice the limit. The look-ahead makes a lamina only while
// the source holds less than the limit, so its laminae hold at most about
// the limit, begun or not; whether or not they were used, at least as much
// again is left for the segments being recorded or waiting in a backlog,
// and how many of those a source can leave open is still bounded.
//
// The attempts from before the caller's process began, when it says how long
// it has run, are not counted: a process that ended left its segments with it,
// and one that keeps crashing would otherwise use up the cap with a lamina a
// time, and record nothing until those attempts expired. That it has just
// started is only its word, so this lets off no more of them than processes
// that kept crashing would have left since the oldest was made, a lamina each
// every restartEvery; the rest count as its own.
//
// It only reads, so a refusal leaves the transaction as it was: the
// look-ahead of SetService.Allocate stops there and keeps the rest.
func (s Core) capOpenAttempts(ctx context.Context, a *allocCtx, src *api.Source, started time.Time, limit int, slack time.Duration) error {
	of := []predicate.Lamina{lamina.SourceIdEQ(mustId(src.GetId()).Uuid())}
	begun := !started.After(a.now.Add(slack))
	if begun {
		of = append(of, lamina.DateStartedLTE(a.now.Add(slack).UTC()))
		limit *= 2
	}
	open := []predicate.Attempt{attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_ALLOCATED)), attempt.DateExpiredGT(a.now), attempt.HasLaminaWith(of...)}
	n, err := s.ent(ctx).Attempt.Query().Where(open...).Count(ctx)
	if err != nil {
		return err
	}
	if n >= limit && !a.since.IsZero() {
		before := append(open, attempt.DateCreatedLT(a.since.UTC()))
		oldest, err := s.ent(ctx).Attempt.Query().Where(before...).Order(ent.Asc(attempt.FieldDateCreated)).First(ctx)
		if err != nil && !ent.IsNotFound(err) {
			return err
		}
		if err == nil {
			others, err := s.ent(ctx).Attempt.Query().Where(before...).Count(ctx)
			if err != nil {
				return err
			}
			n -= min(others, Candidates*(1+int(a.now.Sub(oldest.DateCreated)/restartEvery)))
		}
	}
	if n >= limit {
		return &capError{source: src.GetAlias(), open: n, limit: limit, begun: begun}
	}

	return nil
}

// restartEvery is how often a producer that keeps crashing comes back to ask
// for a lamina, at most: its supervisor waits (5 s in the unit Shale ships),
// and it asks once a camera gave it a keyframe.
const restartEvery = 5 * time.Second

// capError is a new lamina refused at the open-attempt cap (§12.1):
// RESOURCE_EXHAUSTED to the caller of LaminaService.Allocate, and where a
// member's look-ahead stops in SetService.Allocate.
type capError struct {
	source      string
	open, limit int
	begun       bool
}

func (e *capError) GRPCStatus() *status.Status {
	of := "open attempts"
	if e.begun {
		of = "open attempts of segments that have begun"
	}

	return status.Newf(codes.ResourceExhausted, "source %s holds %d %s; the cap is %d", e.source, e.open, of, e.limit)
}

func (e *capError) Error() string { return e.GRPCStatus().Err().Error() }

// Allocate answers allocations for every member of the set up to the
// horizon (§12.1).
func (s coreSet) Allocate(ctx context.Context, req *api.SetAllocateRequest) (*api.SetAllocateResponse, error) {
	f, err := actor(ctx)
	if err != nil {
		return nil, err
	}

	set, err := s.SetServiceServer.Get(ctx, api.SetGetRequest_builder{
		Ref: req.GetRef(),
	}.Build())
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
	a.ahead = true
	a.startedAt(req.GetUptimeMs())
	link := linkOf(set, a.bounds)
	horizon := time.Duration(link.GetAllocationHorizonSeconds()) * time.Second
	if h := time.Duration(req.GetHorizonSeconds()) * time.Second; h > 0 && h < horizon {
		horizon = h
	}
	now := a.now
	if req.GetDateNow() != nil {
		now = req.GetDateNow().AsTime()
		if d := now.Sub(a.now); d > a.bounds.ClockTolerance || d < -a.bounds.ClockTolerance {
			return nil, status.Errorf(codes.InvalidArgument, "now: the producer's clock is off by %s", d)
		}
	}

	managedSet, err := s.cameraManagedSet(ctx, set.GetId())
	if err != nil {
		return nil, err
	}
	if managedSet && kindOf(f.Actor) != DomProducer {
		return nil, denied("managed allocation", "only the assigned Producer may prefetch camera media")
	}
	var out []*api.Allocation
	transaction := s.tx
	if managedSet {
		transaction = s.ownTx
	}
	err = transaction(ctx, func(ctx context.Context, next api.Server) error {
		// The set's row is held before anything else is written, as each
		// slot's allocation holds it (allocateSlot).
		if _, err := s.heldSite(ctx, set.GetId()); err != nil {
			return err
		}
		for _, m := range a.members {
			frozen, sourceEpoch, managed, err := New(next, s.d).cameraAllocationProfile(ctx, m, "", now, true, f.Actor, f.Tenant)
			if err != nil {
				return err
			}
			if managedSet && !managed || managed && frozen == nil {
				continue
			}
			prof := segmentOf(m, set, a.bounds)
			if managed {
				prof = frozen
			}
			if prof == nil {
				continue
			}
			d := time.Duration(prof.GetDurationSeconds()) * time.Second
			start := slotOf(now, set.GetId(), int(m.GetOrdinal()), len(a.members), d)
			for ; !start.After(now.Add(horizon)); start = start.Add(d) {
				al, err := New(next, s.d).allocateSlot(ctx, next, a, m, start, pdid.Nil, f.Actor, f.Tenant, sourceEpoch, true)
				// A member at the open-attempt cap stops its look-ahead
				// there and keeps the nearer slots it got; the other
				// members are not held back by it (§12.1). The refusal
				// wrote nothing, so the transaction goes on; a real
				// failure still ends it.
				var c *capError
				if errors.As(err, &c) {
					s.d.log().Info("look-ahead stops at the open-attempt cap", "source", m.GetAlias(), "open", c.open, "cap", c.limit, "at", start.UTC())
					break
				}
				if err != nil {
					return err
				}
				if al != nil {
					out = append(out, al)
				}
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return api.SetAllocateResponse_builder{ProfileVersion: set.GetProfileVersion(), Allocations: out}.Build(), nil
}

// endpoints resolves a node's data plane for a caller (§34.10).
func (s Core) endpoints(n *ent.Node, caller string, p *api.AddressParams) []*api.Endpoint {
	if n == nil {
		return nil
	}

	return s.nodeEndpoints(NodeAddresses{
		Id:          pdid.Id(n.Id),
		Alias:       n.Alias,
		Interfaces:  n.Interfaces,
		DataAddress: n.DataAddress,
		Dev:         s.d.Dev,
	}, caller, p)
}

// nodeEndpoints is a name the node reports for its data plane as it is,
// since only an operator writes one (`storage.advertise`), for a
// certificate a browser trusts, which names that and no IP (§34.10,
// §33.5); an IP, or every interface, goes through the address resolver.
func (s Core) nodeEndpoints(n NodeAddresses, caller string, p *api.AddressParams) []*api.Endpoint {
	if ep := named(n.DataAddress, n.Dev); ep != nil {
		return []*api.Endpoint{ep}
	}
	r := s.d.Resolve
	if r == nil {
		r = Advertised{}
	}

	return r.Endpoints(n, caller, p)
}
