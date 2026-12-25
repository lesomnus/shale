package core

import (
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/z"
	"github.com/protobuf-orm/ent/dialect"
	"github.com/protobuf-orm/protoc-gen-orm-ent/runtime/enttx"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/token"
)

// Reproductions of the v0.1.0 data-path audit. Each states what should hold
// and fails today, so they run only under SHALE_AUDIT_REPRO=1.
func auditRepro(t *testing.T, finding string) {
	t.Helper()
	if os.Getenv("SHALE_AUDIT_REPRO") == "" {
		t.Skip("repro for audit finding " + finding)
	}
}

// auditStored is the node's event for a candidate's file.
func auditStored(al *api.Allocation, i int, started time.Time, size int64, incomplete bool) *api.Event {
	c := al.GetCandidates()[i]

	return api.Event_builder{Stored: api.LaminaStored_builder{
		LaminaId: al.GetLaminaId(), AttemptId: c.GetAttemptId(), SinkId: c.GetSinkId(), LaminaKey: c.GetLaminaKey(),
		Size: size, Incomplete: incomplete, DateStarted: timestamppb.New(started),
	}.Build()}.Build()
}

func (f *capFixture) auditPush(node []byte, ev *api.Event) {
	f.t.Helper()
	resp, err := f.core.Node().PushEvents(as(mustId(node)), api.NodePushEventsRequest_builder{Events: []*api.Event{ev}}.Build())
	require.NoError(f.t, err)
	require.Equal(f.t, int32(1), resp.GetApplied())
}

// A producer cut off past abandon_timeout still holds the whole segment, and
// uploads it elsewhere in place of the truncated one the node finalized
// (§15, §14). Today the CP hands it nothing to upload to, once it has the
// node's event, and the producer drops the segment as "already stored".
func TestAuditIncompleteLaminaIsReplaceable(t *testing.T) {
	auditRepro(t, "incomplete-not-replaceable")
	f := newCapFixture(t)
	src := f.srcs[0]
	at := f.slot(src).Add(time.Second)
	al, err := f.allocateOne(src, at)
	require.NoError(t, err)
	f.auditPush(al.GetCandidates()[0].GetNodeId(), auditStored(al, 0, at, 4096, true))

	_, rerr := f.core.Lamina().Reallocate(f.ctx, api.LaminaReallocateRequest_builder{Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()}.Build())
	again, err := f.allocateOne(src, at)
	require.NoError(t, err)
	t.Logf("Reallocate: %v; Allocate: %d candidates", rerr, len(again.GetCandidates()))
	require.True(t, rerr == nil || len(again.GetCandidates()) > 0, "nowhere to send the complete segment")
}

// §14: "a lamina already LOST returns to COMMITTED" on a stored event, the
// node's word being final. Today the event of an attempt already STORED is a
// redelivery whatever the lamina's state, so a lamina a false LaminaMissing
// made LOST stays so, through replay and `reconcile --full` alike.
func TestAuditFalselyLostLaminaReturns(t *testing.T) {
	auditRepro(t, "lost-never-healed")
	f := newAcceptFixture(t)
	id, at := f.lamina(time.Hour)
	f.applies(f.stored(id, at, "k", 100, false))
	f.applies(f.missing("k"))
	require.Equal(t, api.LaminaState_LAMINA_STATE_LOST, f.get(id).GetState())
	f.applies(f.stored(id, at, "k", 100, false))
	require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState(), "the node has the file and says so")
}

// straddling moves the fixture to a slot that begins in one hour and ends in
// the next.
func (f *capFixture) straddling(src *api.Source) (slot, next time.Time) {
	for f.now = f.now.Truncate(time.Hour); ; f.now = f.now.Add(time.Hour) {
		next = f.now
		slot = slotOf(next, f.set.GetId(), int(src.GetOrdinal()), len(f.srcs), capSegment)
		if next.Sub(slot) > 5*time.Second && slot.Add(capSegment).Sub(next) > 5*time.Second {
			return slot, next.Add(2 * time.Second)
		}
	}
}

// An attempt has one key for as long as it lives: a renewed token is "at the
// same key" (§12.1). Today the key's hour is of the start each call names, so
// an attempt fetched ahead at its slot, asked for again by the segment's own
// start past the hour, and then renewed, has two; the node answers the
// renewed token 403.
func TestAuditAttemptKeepsItsKey(t *testing.T) {
	auditRepro(t, "key-moves")
	f := newCapFixture(t)
	src := f.srcs[0]
	slot, start := f.straddling(src)
	ahead, err := f.allocateOne(src, slot)
	require.NoError(t, err)
	al, err := f.allocateOne(src, start)
	require.NoError(t, err)
	require.Equal(t, ahead.GetLaminaId(), al.GetLaminaId())
	cand := al.GetCandidates()[0]

	f.now = f.now.Add(5 * time.Minute)
	renewed, err := f.core.Lamina().Renew(f.ctx, api.LaminaRenewRequest_builder{
		Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: cand.GetAttemptId()}.Build(),
	}.Build())
	require.NoError(t, err)
	for _, c := range renewed.GetCandidates() {
		if string(c.GetAttemptId()) == string(cand.GetAttemptId()) {
			claims, err := token.Parse(c.GetToken())
			require.NoError(t, err)
			require.Equal(t, cand.GetLaminaKey(), claims.GetLaminaKey(), "the renewed token names another key than the upload's")
			return
		}
	}
	t.Fatal("not renewed")
}

// auditControl is a node's control API that keeps the keys it was told to
// delete.
type auditControl struct {
	api.NodeControlClient
	deleted []string
}

func (c *auditControl) Delete(_ context.Context, req *api.NodeDeleteRequest, _ ...grpc.CallOption) (*api.NodeDeleteResponse, error) {
	c.deleted = append(c.deleted, req.GetKeys()...)

	return &api.NodeDeleteResponse{}, nil
}

// "Delete now" unlinks every file the CP knows for the lamina, duplicates
// among them (§20.3). Today a duplicate's key is made up again from the
// lamina's date_started, which its commit moved from the slot's start to the
// data's: across an hour it names no file, the node says absent, and the
// copy stays until its own dates pass.
func TestAuditDeleteNowFindsTheDuplicate(t *testing.T) {
	auditRepro(t, "duplicate-survives-delete")
	f := newCapFixture(t)
	src := f.srcs[0]
	slot, start := f.straddling(src)
	al, err := f.allocateOne(src, slot)
	require.NoError(t, err)
	f.auditPush(al.GetCandidates()[0].GetNodeId(), auditStored(al, 0, start, 100, false))
	f.auditPush(al.GetCandidates()[1].GetNodeId(), auditStored(al, 1, start, 100, false))
	_, err = f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{
		Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), DeleteNow: true, Reason: "a privacy request",
	}.Build())
	require.NoError(t, err)

	dup := al.GetCandidates()[1]
	sk, err := f.client.Sink.Get(t.Context(), mustId(dup.GetSinkId()).Uuid())
	require.NoError(t, err)
	c := &auditControl{}
	require.NoError(t, NewDirectives(f.core.d).deletes(t.Context(), c, mustId(dup.GetNodeId()), sk, f.now, false))
	require.Equal(t, []string{dup.GetLaminaKey()}, c.deleted)
}

// What the camera delivered before the producer restarted is on a node, as
// an incomplete lamina, and stays findable. Today the segment after the
// restart is given the same lamina (the slot's, still PENDING), and its
// complete file replaces the earlier footage, which no row names any more.
func TestAuditRestartKeepsTheFootageBeforeIt(t *testing.T) {
	auditRepro(t, "restart-shadows-footage")
	f := newCapFixture(t)
	src := f.srcs[0]
	first := f.slot(src)
	before, err := f.allocateOne(src, first)
	require.NoError(t, err)
	// Forty seconds in, the producer restarts and asks for its segment.
	f.now = first.Add(45 * time.Second)
	again := first.Add(45 * time.Second)
	after, err := f.allocateOne(src, again)
	require.NoError(t, err)

	f.auditPush(before.GetCandidates()[0].GetNodeId(), auditStored(before, 0, first, 20<<20, true))
	f.auditPush(after.GetCandidates()[1].GetNodeId(), auditStored(after, 1, again, 10<<20, false))
	rows, err := f.client.Lamina.Query().Where(lamina.SourceIdEQ(mustId(src.GetId()).Uuid()), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_COMMITTED))).All(t.Context())
	require.NoError(t, err)
	for _, r := range rows {
		if r.DateStarted.Equal(first) {
			return
		}
	}
	t.Fatalf("the %s before the restart are of no lamina; %d committed", again.Sub(first), len(rows))
}

// auditServer calls back at the first Tenant() after it is armed, which is
// where ProposeGc has read the laminae and not yet written them.
type auditServer struct {
	api.Server
	once *sync.Once
	then func()
}

func (s auditServer) Tenant() api.TenantServiceServer {
	s.once.Do(s.then)

	return s.Server.Tenant()
}

func (s auditServer) WithDriver(drv dialect.Driver) (api.Server, error) {
	return enttx.Rebind(s.Server, drv)
}

// A hold a person was answered for is kept (§20.3). Today ProposeGc decides
// on rows it read before its transaction, up to a page of 5,000 of them one
// query each, and writes DELETING over whatever they are by then.
func TestAuditHoldDuringGc(t *testing.T) {
	auditRepro(t, "hold-lost-to-gc")
	f := newCapFixture(t)
	src := f.srcs[0]
	at := f.slot(src)
	al, err := f.allocateOne(src, at)
	require.NoError(t, err)
	cand := al.GetCandidates()[0]
	f.auditPush(cand.GetNodeId(), auditStored(al, 0, at, 100, false))
	ref := api.LaminaRef_builder{Id: al.GetLaminaId()}.Build()
	past := timestamppb.New(f.now.Add(-time.Minute))
	_, err = f.sink.Lamina().Patch(t.Context(), api.LaminaPatchRequest_builder{Ref: ref, DateExpired: past, DateUpdatedForce: z.Ptr(true)}.Build())
	require.NoError(t, err)

	until := timestamppb.New(f.now.Add(365 * 24 * time.Hour))
	f.core.d.Own = auditServer{Server: f.sink, once: &sync.Once{}, then: func() {
		_, err := f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{Ref: ref, DateExpired: until, DateDeleted: until, Reason: "an incident"}.Build())
		require.NoError(t, err, "the hold was answered")
	}}
	resp, err := f.core.Sink().ProposeGc(as(mustId(cand.GetNodeId())), api.SinkProposeGcRequest_builder{
		Ref: api.SinkRef_builder{Id: cand.GetSinkId()}.Build(), Reason: api.GcReason_GC_REASON_PRESSURE, BytesNeeded: 1000,
		Candidates: []*api.GcCandidate{api.GcCandidate_builder{LaminaKey: cand.GetLaminaKey(), Size: 100, DateExpired: past}.Build()},
	}.Build())
	require.NoError(t, err)
	v, err := f.sink.Lamina().Get(t.Context(), api.LaminaGetRequest_builder{Ref: ref}.Build())
	require.NoError(t, err)
	require.Equal(t, until.AsTime(), v.GetDateExpired().AsTime(), "the hold is on the row")
	require.False(t, resp.GetDecisions()[0].GetApproved(), "held for a year, and approved for deletion; it is %s", v.GetState())
}

// together runs the events' transactions so that both have begun before
// either reads.
func (f *acceptFixture) together(evs ...*api.Event) {
	f.t.Helper()
	var in, done sync.WaitGroup
	in.Add(len(evs))
	var mu sync.Mutex
	seen := map[*api.Event]bool{}
	f.core.d.eventTried = func(_ context.Context, ev *api.Event) error {
		mu.Lock()
		first := !seen[ev]
		seen[ev] = true
		mu.Unlock()
		if first {
			in.Done()
			in.Wait()
		}

		return nil
	}
	defer func() { f.core.d.eventTried = nil }()
	for _, ev := range evs {
		done.Go(func() {
			_, err := f.push(ev)
			if err != nil {
				f.t.Error(err)
			}
		})
	}
	done.Wait()
}

// Two nodes' stored events of one lamina at once: one wins, and the complete
// one if there is one (§14). Today applyStored reads the lamina with nothing
// held, so on PostgreSQL both find it PENDING, both win, and the last to
// write is the lamina's file, the truncated one as well as the other.
func TestAuditConcurrentStoredEventsOneWinner(t *testing.T) {
	auditRepro(t, "two-winners")
	f := newAcceptFixtureOn(t, pgConfig(t))
	both, truncated := 0, 0
	const rounds = 50
	for range rounds {
		id, whole := f.lamina(time.Hour)
		cut := f.another(id)
		f.together(f.stored(id, whole, "whole-"+id.String(), 100, false), f.stored(id, cut, "cut-"+id.String(), 40, true))
		n, err := f.core.d.Ent.Attempt.Query().Where(attempt.LaminaIdEQ(id.Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_STORED))).Count(t.Context())
		require.NoError(t, err)
		if n > 1 {
			both++
		}
		if strings.HasPrefix(f.get(id).GetLaminaKey(), "cut-") {
			truncated++
		}
	}
	require.Zero(t, both+truncated, "of %d laminae, %d have two winners and %d point at the truncated file", rounds, both, truncated)
}

// Commits of one tenant at once all count (§21.4). Today stored_bytes is
// read and written back with nothing held.
func TestAuditConcurrentStoredBytes(t *testing.T) {
	auditRepro(t, "stored-bytes-drift")
	f := newAcceptFixtureOn(t, pgConfig(t))
	const rounds = 50
	for range rounds {
		a, at := f.lamina(time.Hour)
		b, bt := f.lamina(time.Hour)
		f.together(f.stored(a, at, a.String(), 100, false), f.stored(b, bt, b.String(), 100, false))
	}
	require.Equal(t, int64(rounds*200), f.storedBytes())
}

// auditNode is a node whose GC round does not end.
type auditNode struct {
	api.UnimplementedNodeControlServer
	told  chan struct{}
	once  sync.Once
	stuck chan struct{}
}

func (n *auditNode) SetSinkState(context.Context, *api.NodeSetSinkStateRequest) (*api.NodeSetSinkStateResponse, error) {
	n.once.Do(func() { close(n.told) })

	return &api.NodeSetSinkStateResponse{}, nil
}

func (n *auditNode) Gc(ctx context.Context, _ *api.NodeGcRequest) (*api.NodeGcResponse, error) {
	select {
	case <-n.stuck:
	case <-ctx.Done():
	}

	return &api.NodeGcResponse{}, nil
}

// One node that is slow to answer does not keep the others from being told
// (§34.9): quarantines and "delete now" wait on it otherwise. Today the
// leader tells the nodes one after another; a Gc may hold it ten minutes
// and a Reconcile an hour.
func TestAuditOneStuckNodeHoldsNoOther(t *testing.T) {
	auditRepro(t, "directives-serial")
	f := newCapFixture(t)
	stuck := make(chan struct{})
	servers := map[pdid.Id]*auditNode{}
	addrs := map[string]string{}
	for i, id := range f.nodes {
		n := &auditNode{told: make(chan struct{}), stuck: stuck}
		servers[id] = n
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		gs := grpc.NewServer()
		api.RegisterNodeControlServer(gs, n)
		go gs.Serve(l)
		defer gs.Stop()
		addrs[l.Addr().String()] = id.String()
		_, err = f.sink.Node().Patch(t.Context(), api.NodePatchRequest_builder{Ref: api.NodeRef_builder{Id: id.Bytes()}.Build(), ControlAddress: z.Ptr(l.Addr().String()), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		if i == 0 {
			_, err = f.sink.Sink().Patch(t.Context(), api.SinkPatchRequest_builder{Ref: api.SinkRef_builder{Id: f.sinks[i].Bytes()}.Build(), Labels: map[string]string{LabelGc: "run"}, DateUpdatedForce: z.Ptr(true)}.Build())
			require.NoError(t, err)
		}
	}
	f.core.d.DialNode = func(_ context.Context, addr string, _ pdid.Id) (*grpc.ClientConn, error) {
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	done := make(chan struct{})
	go func() { defer close(done); NewDirectives(f.core.d).Once(context.Background()) }()
	defer func() { close(stuck); <-done }()
	for _, id := range f.nodes[1:] {
		select {
		case <-servers[id].told:
		case <-time.After(10 * time.Second):
			t.Fatal("ten seconds, and a healthy node was told nothing")
		}
	}
}
