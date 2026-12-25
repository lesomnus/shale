package core

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/z"
	"github.com/protobuf-orm/ent/dialect"
	"github.com/protobuf-orm/protoc-gen-orm-ent/runtime/enttx"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
)

// onAccept and onCap run a test on SQLite, and on PostgreSQL where
// SHALE_E2E_DB_DSN names one.
func onAccept(t *testing.T, run func(t *testing.T, f *acceptFixture)) {
	t.Run("SQLite", func(t *testing.T) { run(t, newAcceptFixture(t)) })
	t.Run("PostgreSQL", func(t *testing.T) { run(t, newAcceptFixtureOn(t, pgConfig(t))) })
}

func onCap(t *testing.T, run func(t *testing.T, f *capFixture)) {
	t.Run("SQLite", func(t *testing.T) { run(t, newCapFixture(t)) })
	t.Run("PostgreSQL", func(t *testing.T) { run(t, newCapFixtureOn(t, pgConfig(t))) })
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

// §14: "a lamina already LOST returns to COMMITTED" on a stored event, the
// node's word being final. Before, the event of an attempt already STORED
// was a redelivery whatever the lamina's state, so a lamina a false
// LaminaMissing made LOST stayed so (#411).
func TestAuditFalselyLostLaminaReturns(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		id, at := f.lamina(time.Hour)
		f.applies(f.stored(id, at, "k", 100, false))
		f.applies(f.missing("k"))
		require.Equal(t, api.LaminaState_LAMINA_STATE_LOST, f.get(id).GetState())
		require.Zero(t, f.storedBytes())
		f.applies(f.stored(id, at, "k", 100, false))
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState(), "the node has the file and says so")
		require.Nil(t, f.get(id).GetDateFinished())
		require.Equal(t, int64(100), f.storedBytes(), "it counts again")
		f.applies(f.stored(id, at, "k", 100, false))
		require.Equal(t, int64(100), f.storedBytes(), "once")
	})
}

// A lamina whose file is truly gone comes back by a duplicate's, and by a
// truncated duplicate only until a whole one is told of.
func TestLostLaminaReturnsByItsDuplicate(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		id, first := f.lamina(time.Hour)
		cut, whole := f.another(id), f.another(id)
		f.applies(f.stored(id, first, "first", 100, false), f.stored(id, cut, "cut", 40, true), f.stored(id, whole, "whole", 100, false))
		require.Equal(t, "first", f.get(id).GetLaminaKey())
		f.applies(f.missing("first"))

		f.applies(f.stored(id, cut, "cut", 40, true))
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
		require.Equal(t, "cut", f.get(id).GetLaminaKey())
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attempt(first).GetState())
		require.Equal(t, int64(40), f.storedBytes())

		f.applies(f.stored(id, whole, "whole", 100, false))
		require.Equal(t, "whole", f.get(id).GetLaminaKey())
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_STORED, f.attempt(whole).GetState())
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attempt(cut).GetState())
		require.Equal(t, int64(100), f.storedBytes())
	})
}

// auditServer calls back at the first Tenant() after it is armed, which is
// where ProposeGc had read the laminae and not yet written them.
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

// gcCase is an expired lamina and a year's hold of it.
type gcCase struct {
	ref   *api.LaminaRef
	cand  *api.Candidate
	past  *timestamppb.Timestamp
	until *timestamppb.Timestamp
}

func (f *capFixture) gcCase(t *testing.T) gcCase {
	src := f.srcs[0]
	at := f.slot(src)
	al, err := f.allocateOne(src, at)
	require.NoError(t, err)
	c := gcCase{ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), cand: al.GetCandidates()[0],
		past: timestamppb.New(f.now.Add(-time.Minute)), until: timestamppb.New(f.now.Add(365 * 24 * time.Hour))}
	f.auditPush(c.cand.GetNodeId(), auditStored(al, 0, at, 100, false))
	_, err = f.sink.Lamina().Patch(t.Context(), api.LaminaPatchRequest_builder{Ref: c.ref, DateExpired: c.past, DateUpdatedForce: z.Ptr(true)}.Build())
	require.NoError(t, err)

	return c
}

func (f *capFixture) hold(c gcCase) error {
	_, err := f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{Ref: c.ref, DateExpired: c.until, DateDeleted: c.until, Reason: "an incident"}.Build())

	return err
}

func (f *capFixture) gc(c gcCase) (*api.SinkProposeGcResponse, error) {
	return f.core.Sink().ProposeGc(as(mustId(c.cand.GetNodeId())), api.SinkProposeGcRequest_builder{
		Ref: api.SinkRef_builder{Id: c.cand.GetSinkId()}.Build(), Reason: api.GcReason_GC_REASON_PRESSURE, BytesNeeded: 1000,
		Candidates: []*api.GcCandidate{api.GcCandidate_builder{LaminaKey: c.cand.GetLaminaKey(), Size: 100, DateExpired: c.past}.Build()},
	}.Build())
}

func (f *capFixture) laminaRow(t *testing.T, ref *api.LaminaRef) *api.Lamina {
	v, err := f.sink.Lamina().Get(t.Context(), api.LaminaGetRequest_builder{Ref: ref}.Build())
	require.NoError(t, err)

	return v
}

// A hold a person was answered for is kept (§20.3). Before, ProposeGc
// decided on rows it read before its transaction, and wrote DELETING over
// whatever they were by then (#411).
func TestAuditHoldDuringGc(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		c := f.gcCase(t)
		f.core.d.Own = auditServer{Server: f.sink, once: &sync.Once{}, then: func() {
			require.NoError(t, f.hold(c), "the hold was answered")
		}}
		resp, err := f.gc(c)
		require.NoError(t, err)
		v := f.laminaRow(t, c.ref)
		require.Equal(t, c.until.AsTime(), v.GetDateExpired().AsTime(), "the hold is on the row")
		require.False(t, resp.GetDecisions()[0].GetApproved(), "held for a year, and approved for deletion; it is %s", v.GetState())
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, v.GetState())
	})
}

// A hold asked for while a round decides waits for it, and is then refused
// rather than answered and not kept.
func TestHoldWaitsForGc(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		c := f.gcCase(t)
		var hold error
		heldOpen(t, func(fn func(context.Context)) { f.core.d.gcHeld = fn }, func() error {
			_, err := f.gc(c)
			return err
		}, func() error { hold = f.hold(c); return nil })
		require.Equal(t, codes.FailedPrecondition, status.Code(hold), "%v", hold)
		require.Contains(t, hold.Error(), "already LAMINA_STATE_DELETING")
		require.Equal(t, c.past.AsTime().Truncate(time.Microsecond), f.laminaRow(t, c.ref).GetDateExpired().AsTime())
	})
}

// The same race the other way: Reschedule read the lamina, and a round
// approved its deletion before the dates were written. Before, the dates
// were written over a DELETING lamina and the hold answered.
func TestRescheduleReadsAgainOnceItHolds(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		c := f.gcCase(t)
		err := heldBeside(t, func(fn func(context.Context)) { f.core.d.rescheduleRead = fn }, func() error { return f.hold(c) }, func() error {
			resp, err := f.gc(c)
			if err == nil && !resp.GetDecisions()[0].GetApproved() {
				err = fmt.Errorf("not approved")
			}
			return err
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		v := f.laminaRow(t, c.ref)
		require.Equal(t, api.LaminaState_LAMINA_STATE_DELETING, v.GetState())
		require.NotEqual(t, c.until.AsTime(), v.GetDateExpired().AsTime())
	})
}

// together runs the events' transactions so that, on PostgreSQL, both have
// begun before either reads. On SQLite the second cannot begin until the
// first ends, and they only start together.
func (f *acceptFixture) together(evs ...*api.Event) {
	f.t.Helper()
	var in, done sync.WaitGroup
	in.Add(len(evs))
	if f.core.driver().Dialect() != dialect.SQLite {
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
	}
	for _, ev := range evs {
		done.Go(func() {
			n, err := f.push(ev)
			if err != nil {
				f.t.Error(err)
			} else if n != 1 {
				f.t.Error("an event was refused")
			}
		})
	}
	done.Wait()
}

// Two nodes' stored events of one lamina at once: one wins, the complete one
// if there is one (§14), and neither is a deadlock's victim. Before,
// applyStored read the lamina with nothing held, so on PostgreSQL both found
// it PENDING, both won, and the last to write was the lamina's file (#411).
func TestAuditConcurrentStoredEventsOneWinner(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		logs := f.logged()
		defer func() {
			if t.Failed() {
				t.Log(logs.String())
			}
		}()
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
			require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attempt(cut).GetState())
		}
		require.Zero(t, both+truncated, "of %d laminae, %d have two winners and %d point at the truncated file", rounds, both, truncated)
		require.Equal(t, int64(rounds*100), f.storedBytes())
		require.NotContains(t, logs.String(), "event tried again")
	})
}

// Two nodes' stored events of a lamina the CP has no row of (§29): the
// first recreates it and the second finds it. Before, on PostgreSQL, both
// recreated it and the second was refused for good.
func TestConcurrentStoredEventsRecreateOnce(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		for range 20 {
			id := pdid.New(DomLamina)
			ev := func(key string) *api.Event {
				v := f.stored(id, pdid.New(DomAttempt), key+id.String(), 100, false)
				v.GetStored().SetRecord(api.LaminaRecord_builder{
					TenantId: f.tenant.GetId(), SetId: f.set.GetId(), SourceId: f.src.GetId(),
					DateStartedMs: f.now.UnixMilli(), DateExpiredMs: f.now.Add(time.Hour).UnixMilli(),
				}.Build())
				return v
			}
			f.together(ev("a"), ev("b"))
			require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
		}
		require.Equal(t, int64(2000), f.storedBytes())
	})
}

// Commits of one tenant at once all count (§21.4). Before, stored_bytes was
// read and written back with nothing held (#411).
func TestAuditConcurrentStoredBytes(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		const rounds = 50
		for range rounds {
			a, at := f.lamina(time.Hour)
			b, bt := f.lamina(time.Hour)
			f.together(f.stored(a, at, a.String(), 100, false), f.stored(b, bt, b.String(), 100, false))
		}
		require.Equal(t, int64(rounds*200), f.storedBytes())
	})
}

// A tenant's stored bytes stop at zero.
func TestStoredBytesNotBelowZero(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		id, at := f.lamina(time.Hour)
		f.applies(f.stored(id, at, "k", 100, false))
		_, err := f.sink.Tenant().Patch(t.Context(), api.TenantPatchRequest_builder{Ref: f.tenant, StoredBytes: z.Ptr(int64(30)), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		f.applies(f.missing("k"))
		require.Zero(t, f.storedBytes())
	})
}

// Producers that report a node at once all count in its score (§27).
func TestConcurrentProducerReports(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				if err := f.core.producerReport(t.Context(), f.node, pdid.New(DomProducer), f.now); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		n, err := f.core.d.Ent.Node.Get(t.Context(), f.node.Uuid())
		require.NoError(t, err)
		require.InDelta(t, 20*ScoreProducerReport, n.FailureScore, 0.01)
	})
}

// A lamina the jobs are about to remove as one nobody stored, and a node's
// stored event landing first: it stays. Before, the row was removed.
func TestEraseKeepsWhatLanded(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		id, at := f.lamina(-time.Hour)
		o, err := f.core.d.Ent.Lamina.Get(t.Context(), id.Uuid())
		require.NoError(t, err)
		gone := true
		require.NoError(t, heldBeside(t, func(fn func(context.Context)) { f.core.d.eraseRead = fn }, func() error {
			v, err := NewJobs(f.core.d).eraseLamina(t.Context(), o)
			gone = v
			return err
		}, func() error { return store(f.core, f.node, f.sinkId, id, at) }))
		require.False(t, gone)
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_STORED, f.attempt(at).GetState())
	})
}

// The producer gives up on a lamina as a node stores it: whichever was
// first, neither is a deadlock and the lamina is the node's.
func TestReportFailureBesideAStoredEvent(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		logs := f.logged()
		id, a := f.lamina(time.Hour)
		f.another(id)
		heldOpen(t, func(fn func(context.Context)) { f.core.d.failureHeld = fn }, func() error {
			_, err := f.core.Lamina().ReportFailure(as(f.producer), api.LaminaReportFailureRequest_builder{Ref: api.LaminaRef_builder{Id: id.Bytes()}.Build(), Reason: "gave up"}.Build())
			return err
		}, func() error { return store(f.core, f.node, f.sinkId, id, a) })
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_STORED, f.attempt(a).GetState())
		require.NotContains(t, logs.String(), "event tried again")
	})
}

// Everything that writes laminae, their attempts and the tenant's bytes, at
// once over the same few laminae: no transaction is a deadlock's victim, and
// the bytes are the laminae's in the end. SQLite has one writer; this is
// PostgreSQL's.
func TestWritersTakeOneOrder(t *testing.T) {
	f := newAcceptFixtureOn(t, pgConfig(t))
	ctx, tenant := t.Context(), mustId(f.tenant.GetId())
	person := frame.Into(context.Background(), frame.New(pdid.New(DomHolder), tenant, frame.Whole()))
	type one struct {
		id  pdid.Id
		ats [2]pdid.Id
	}
	var ls []one
	for range 6 {
		id, a := f.lamina(time.Hour)
		ls = append(ls, one{id, [2]pdid.Id{a, f.another(id)}})
	}
	logs := &lockedLog{}
	f.core.d.Log = slog.New(slog.NewTextHandler(logs, nil))
	site, err := f.sink.Site().Add(ctx, api.SiteAddRequest_builder{Tenant: f.tenant, Alias: "yard"}.Build())
	require.NoError(t, err)

	key := func(l one, i int) string { return fmt.Sprintf("%s.%d", l.id, i) }
	acts := []func(r *rand.Rand) error{
		func(r *rand.Rand) error {
			l, i := ls[r.IntN(len(ls))], r.IntN(2)
			_, err := f.push(f.stored(l.id, l.ats[i], key(l, i), int64(10+i), i == 1))
			return err
		},
		func(r *rand.Rand) error {
			_, err := f.push(f.missing(key(ls[r.IntN(len(ls))], r.IntN(2))))
			return err
		},
		func(r *rand.Rand) error {
			_, err := f.core.Lamina().Reschedule(person, api.LaminaRescheduleRequest_builder{
				Set: api.SetRef_builder{Id: f.set.GetId()}.Build(), DateFrom: timestamppb.New(f.now.Add(-time.Hour)), DateTo: timestamppb.New(f.now.Add(time.Hour)),
				DateExpired: timestamppb.New(f.now.Add(time.Duration(r.IntN(1000)-900) * time.Hour)), Reason: "again",
			}.Build())
			return err
		},
		func(r *rand.Rand) error {
			var cs []*api.GcCandidate
			for _, j := range r.Perm(len(ls)) {
				cs = append(cs, api.GcCandidate_builder{LaminaKey: key(ls[j], r.IntN(2)), Size: 10}.Build())
			}
			_, err := f.core.Sink().ProposeGc(as(f.node), api.SinkProposeGcRequest_builder{
				Ref: api.SinkRef_builder{Id: f.sinkId.Bytes()}.Build(), Reason: api.GcReason_GC_REASON_PRESSURE, BytesNeeded: 10, Candidates: cs,
			}.Build())
			return err
		},
		func(r *rand.Rand) error {
			l := ls[r.IntN(len(ls))]
			_, err := f.core.Lamina().ReportFailure(as(f.producer), api.LaminaReportFailureRequest_builder{Ref: api.LaminaRef_builder{Id: l.id.Bytes()}.Build(), Reason: "gave up"}.Build())
			return err
		},
		func(r *rand.Rand) error {
			// What a placing writes, back and forth.
			from, to := []byte(nil), mustId(site.GetId())
			v, err := f.core.d.Ent.Set.Get(ctx, mustId(f.set.GetId()).Uuid())
			if err != nil || !isZero(v.SiteId) {
				return err
			}
			return f.core.ownTx(ctx, func(ctx context.Context, own api.Server) error {
				_, err := f.core.placeRows(ctx, mustId(f.set.GetId()), tenant, from, to)
				return err
			})
		},
	}
	var wg sync.WaitGroup
	for w := range 12 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 411))
			for range 60 {
				err := acts[r.IntN(len(acts))](r)
				if err != nil && strings.Contains(err.Error(), "deadlock") {
					t.Error(err)
				}
				if err != nil && status.Code(err) != codes.Aborted {
					t.Log(err)
				}
			}
		})
	}
	wg.Wait()
	require.NotContains(t, logs.String(), "40P01")

	rows, err := f.core.d.Ent.Lamina.Query().Where(lamina.StateIn(int32(api.LaminaState_LAMINA_STATE_COMMITTED), int32(api.LaminaState_LAMINA_STATE_DELETING))).All(ctx)
	require.NoError(t, err)
	var sum int64
	for _, o := range rows {
		sum += o.Size
	}
	require.Equal(t, sum, f.storedBytes())
	for _, l := range ls {
		n, err := f.core.d.Ent.Attempt.Query().Where(attempt.LaminaIdEQ(l.id.Uuid()), attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_STORED))).Count(ctx)
		require.NoError(t, err)
		require.LessOrEqual(t, n, 1)
	}
}

type lockedLog struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.String()
}

// waitsForLock waits until a session of the test's database waits for a
// lock.
func waitsForLock(t *testing.T) {
	t.Helper()
	db, err := sql.Open("pgx", os.Getenv("SHALE_E2E_DB_DSN"))
	require.NoError(t, err)
	defer db.Close()
	require.Eventually(t, func() bool {
		var n int
		err := db.QueryRowContext(t.Context(), "select count(*) from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'").Scan(&n)
		return err == nil && n > 0
	}, 5*time.Second, 10*time.Millisecond, "nothing waits for a lock")
}

// auditNode is a node whose GC round does not end.
type auditNode struct {
	api.UnimplementedNodeControlServer
	told  chan struct{}
	once  sync.Once
	stuck chan struct{}

	mu  sync.Mutex
	gcs int
	// absent answers every Delete with the files gone; else they fail.
	absent  bool
	deleted map[string]int
	// records are the files the node has; Reconcile answers those committed
	// after what it is asked from, as a node does.
	records []*api.LaminaStored
	// refuse is what a call about a sink is refused with, if anything.
	refuse func(call string, sink []byte) error
	// states, asked and dated are the calls that came.
	states int
	asked  []*api.NodeReconcileRequest
	dated  int
}

func (n *auditNode) refused(call string, sink []byte) error {
	if n.refuse == nil {
		return nil
	}

	return n.refuse(call, sink)
}

// with runs f beside no call.
func (n *auditNode) with(f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	f()
}

func (n *auditNode) SetSinkState(context.Context, *api.NodeSetSinkStateRequest) (*api.NodeSetSinkStateResponse, error) {
	n.once.Do(func() { close(n.told) })
	n.with(func() { n.states++ })

	return &api.NodeSetSinkStateResponse{}, nil
}

func (n *auditNode) Gc(ctx context.Context, req *api.NodeGcRequest) (*api.NodeGcResponse, error) {
	n.mu.Lock()
	n.gcs++
	err := n.refused("Gc", req.GetSinkId())
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case <-n.stuck:
	case <-ctx.Done():
	}

	return &api.NodeGcResponse{}, nil
}

func (n *auditNode) Delete(_ context.Context, req *api.NodeDeleteRequest) (*api.NodeDeleteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []*api.NodeDeleteResponse_Key
	for _, k := range req.GetKeys() {
		if n.deleted == nil {
			n.deleted = map[string]int{}
		}
		n.deleted[k]++
		r := api.DeleteResult_DELETE_RESULT_FAILED
		if n.absent {
			r = api.DeleteResult_DELETE_RESULT_ABSENT
		}
		out = append(out, api.NodeDeleteResponse_Key_builder{Key: k, Result: r}.Build())
	}

	return api.NodeDeleteResponse_builder{Keys: out}.Build(), nil
}

func (n *auditNode) SetDates(_ context.Context, req *api.NodeSetDatesRequest) (*api.NodeSetDatesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dated++
	if err := n.refused("SetDates", req.GetSinkId()); err != nil {
		return nil, err
	}

	return &api.NodeSetDatesResponse{}, nil
}

func (n *auditNode) Reconcile(req *api.NodeReconcileRequest, out grpc.ServerStreamingServer[api.NodeReconcileResponse]) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.asked = append(n.asked, req)
	if err := n.refused("Reconcile", req.GetSinkId()); err != nil {
		return err
	}
	for _, r := range n.records {
		if string(r.GetSinkId()) != string(req.GetSinkId()) || req.GetDateSince() != nil && !r.GetDateCommitted().AsTime().After(req.GetDateSince().AsTime()) {
			continue
		}
		if err := out.Send(api.NodeReconcileResponse_builder{Record: r}.Build()); err != nil {
			return err
		}
	}

	return nil
}

func (n *auditNode) rounds() int {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.gcs
}

// serve serves the node's control API and answers a client of it.
func (n *auditNode) serve(t *testing.T) (string, api.NodeControlClient) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	api.RegisterNodeControlServer(gs, n)
	go gs.Serve(l)
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return l.Addr().String(), api.NewNodeControlClient(conn)
}

// controls gives every node of the fixture a control API; the first's sink
// is asked for a GC round, which does not end until stuck is closed.
func (f *capFixture) controls(t *testing.T, stuck chan struct{}) map[pdid.Id]*auditNode {
	servers := map[pdid.Id]*auditNode{}
	for i, id := range f.nodes {
		n := &auditNode{told: make(chan struct{}), stuck: stuck}
		servers[id] = n
		addr, _ := n.serve(t)
		_, err := f.sink.Node().Patch(t.Context(), api.NodePatchRequest_builder{Ref: api.NodeRef_builder{Id: id.Bytes()}.Build(), ControlAddress: z.Ptr(addr), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		if i == 0 {
			_, err = f.sink.Sink().Patch(t.Context(), api.SinkPatchRequest_builder{Ref: api.SinkRef_builder{Id: f.sinks[i].Bytes()}.Build(), Labels: map[string]string{LabelGc: "run"}, DateUpdatedForce: z.Ptr(true)}.Build())
			require.NoError(t, err)
		}
	}
	f.core.d.DialNode = func(_ context.Context, addr string, _ pdid.Id) (*grpc.ClientConn, error) {
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	f.core.d.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	return servers
}

// One node that is slow to answer does not keep the others from being told
// (§34.9). Before, the leader told the nodes one after another; a Gc may
// hold it ten minutes and a Reconcile an hour (#411).
func TestAuditOneStuckNodeHoldsNoOther(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		stuck := make(chan struct{})
		servers := f.controls(t, stuck)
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
	})
}

// The loop beside a node that is stuck: the next ticks tell the others what
// changed since, the stuck node is asked once and not again, a node that is
// down has its call ended, and the loop ends with nothing left running.
func TestDirectivesGoOnBesideAStuckNode(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		stuck := make(chan struct{})
		defer close(stuck)
		servers := f.controls(t, stuck)
		s := NewDirectives(f.core.d)
		s.Every = 10 * time.Millisecond
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ended := make(chan error, 1)
		go func() { ended <- s.Spin(ctx) }()

		slow, other := servers[f.nodes[0]], servers[f.nodes[1]]
		require.Eventually(t, func() bool { return slow.rounds() == 1 }, 10*time.Second, 5*time.Millisecond)
		select {
		case <-other.told:
		case <-time.After(10 * time.Second):
			t.Fatal("a healthy node was told nothing")
		}
		_, err := f.sink.Sink().Patch(t.Context(), api.SinkPatchRequest_builder{Ref: api.SinkRef_builder{Id: f.sinks[1].Bytes()}.Build(), Labels: map[string]string{LabelGc: "run"}, DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		require.Eventually(t, func() bool { return other.rounds() == 1 }, 10*time.Second, 5*time.Millisecond, "a later tick reaches it")
		time.Sleep(20 * s.Every)
		require.Equal(t, 1, slow.rounds(), "one worker to a node")

		// Unheard for long: the call it is in is ended.
		_, err = f.sink.Node().Patch(t.Context(), api.NodePatchRequest_builder{Ref: api.NodeRef_builder{Id: f.nodes[0].Bytes()}.Build(), DateSeen: timestamppb.New(f.now.Add(-2 * f.core.d.nodeDownAfter())), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		busy := func(id pdid.Id) bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			_, ok := s.busy[id]
			return ok
		}
		require.Eventually(t, func() bool { return !busy(f.nodes[0]) }, 10*time.Second, 5*time.Millisecond)
		require.True(t, busy(f.nodes[1]))

		cancel()
		select {
		case err := <-ended:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("the loop did not end")
		}
		require.Empty(t, s.busy)
		require.Empty(t, s.conns)
	})
}

// More files to delete than one page holds, none of which the node can
// delete: every one is asked for. Before, a page of 500 in no order was
// asked for, and the same ones again. A duplicate found gone is over, and
// asked for no more; before, it was asked for on every pass.
func TestDeletesReachEveryFile(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		ctx := t.Context()
		const n = deletePage + 20
		require.NoError(t, f.core.ownTx(ctx, func(ctx context.Context, own api.Server) error {
			db := f.core.ent(ctx)
			for range n {
				id, dup := pdid.New(DomLamina), pdid.New(DomAttempt)
				if _, err := own.Lamina().Add(ctx, api.LaminaAddRequest_builder{
					Id: id.Bytes(), Tenant: f.tenant, Set: api.SetRef_builder{Id: f.set.GetId()}.Build(), Source: api.SourceRef_builder{Id: f.src.GetId()}.Build(),
					State: api.LaminaState_LAMINA_STATE_DELETING, DateStarted: timestamppb.New(f.now), LaminaKey: "won/" + id.String(), Sink: api.SinkRef_builder{Id: f.sinkId.Bytes()}.Build(),
				}.Build()); err != nil {
					return err
				}
				if _, err := own.Attempt().Add(ctx, api.AttemptAddRequest_builder{
					Id: dup.Bytes(), Tenant: f.tenant, Lamina: api.LaminaRef_builder{Id: id.Bytes()}.Build(),
					Sink: api.SinkRef_builder{Id: f.sinkId.Bytes()}.Build(), Node: api.NodeRef_builder{Id: f.node.Bytes()}.Build(),
					State: api.AttemptState_ATTEMPT_STATE_DUPLICATE, DateExpired: timestamppb.New(f.now), LaminaKey: z.Ptr(LaminaKey(f.now, id, dup)),
				}.Build()); err != nil {
					return err
				}
			}
			_, err := db.Lamina.Query().Count(ctx)
			return err
		}))
		sk, err := f.core.d.Ent.Sink.Get(ctx, f.sinkId.Uuid())
		require.NoError(t, err)
		f.core.d.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
		node := &auditNode{}
		_, client := node.serve(t)
		s := NewDirectives(f.core.d)
		pass := func() { require.NoError(t, s.deletes(ctx, client, f.node, sk, f.now, false)) }

		pass()
		require.Len(t, node.deleted, 2*deletePage)
		pass()
		require.Len(t, node.deleted, 2*n, "the files past the first page")
		pass()
		for k, times := range node.deleted {
			require.Equal(t, 1, times, "%s is sent once in resendAfter", k)
		}
		s.forgetSent(f.now.Add(resendAfter))
		require.Empty(t, s.sentAt)

		node.absent = true
		s = NewDirectives(f.core.d)
		pass()
		pass()
		left, err := f.core.d.Ent.Attempt.Query().Where(attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE))).Count(ctx)
		require.NoError(t, err)
		require.Zero(t, left)
		left, err = f.core.d.Ent.Lamina.Query().Where(lamina.StateNEQ(int32(api.LaminaState_LAMINA_STATE_DELETED))).Count(ctx)
		require.NoError(t, err)
		require.Zero(t, left)
		node.deleted = nil
		pass()
		require.Empty(t, node.deleted, "nothing is left to ask for")
	})
}

// A lamina rescheduled while its node is told the dates before: the node is
// owed the new ones still. Before, the row said they were synced.
func TestDatesChangedWhileTold(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		c := f.gcCase(t)
		require.NoError(t, f.hold(c))
		sk, err := f.client.Sink.Get(t.Context(), mustId(c.cand.GetSinkId()).Uuid())
		require.NoError(t, err)
		_, client := (&auditNode{}).serve(t)
		s := NewDirectives(f.core.d)
		c.until = timestamppb.New(c.until.AsTime().Add(24 * time.Hour))
		require.NoError(t, heldBeside(t, func(fn func(context.Context)) { f.core.d.datesTold = fn }, func() error {
			return s.dates(t.Context(), client, sk)
		}, func() error { return f.hold(c) }))
		require.False(t, f.laminaRow(t, c.ref).GetDatesSynced())
		require.NoError(t, s.dates(t.Context(), client, sk))
		require.True(t, f.laminaRow(t, c.ref).GetDatesSynced())
	})
}

// `reconcile --full` heals a falsely LOST lamina: the node's record of a
// file the CP knew brings it back.
func TestReconcileBringsBackALostLamina(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		id, at := f.lamina(time.Hour)
		f.applies(f.stored(id, at, "k", 100, false), f.missing("k"))
		sk, err := f.core.d.Ent.Sink.Get(t.Context(), f.sinkId.Uuid())
		require.NoError(t, err)
		_, client := (&auditNode{records: []*api.LaminaStored{f.stored(id, at, "k", 100, false).GetStored()}}).serve(t)
		require.NoError(t, NewDirectives(f.core.d).reconcile(t.Context(), client, f.node, sk, true, f.now))
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.get(id).GetState())
		require.Equal(t, int64(100), f.storedBytes())
	})
}

// The instruments are made once, whoever asks first (the race detector's).
func TestMetricsMadeOnce(t *testing.T) {
	d := &Deps{}
	var wg sync.WaitGroup
	ms := make([]*Metrics, 8)
	for i := range ms {
		wg.Go(func() { ms[i] = d.metrics() })
	}
	wg.Wait()
	for _, m := range ms {
		require.Same(t, ms[0], m)
	}
}

// A request an operator makes of a sink while another is carried out stays
// on its row. Before, the row's labels were written back as they were read
// before the round, and the request was lost.
func TestRequestMadeMeanwhileStays(t *testing.T) {
	onAccept(t, func(t *testing.T, f *acceptFixture) {
		ref := api.SinkRef_builder{Id: f.sinkId.Bytes()}.Build()
		_, err := f.sink.Sink().Patch(t.Context(), api.SinkPatchRequest_builder{Ref: ref, Attachment: z.Ptr(api.SinkAttachment_SINK_ATTACHMENT_ATTACHED), DateUpdatedForce: z.Ptr(true)}.Build())
		require.NoError(t, err)
		_, err = f.core.Sink().Reconcile(as(f.node), api.SinkReconcileRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		sk, err := f.core.d.Ent.Sink.Get(t.Context(), f.sinkId.Uuid())
		require.NoError(t, err)
		_, err = f.core.Sink().Gc(as(f.node), api.SinkGcRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		s := NewDirectives(f.core.d)
		require.NoError(t, s.served(t.Context(), sk, LabelReconcile, nil))
		got, err := f.core.d.Ent.Sink.Get(t.Context(), f.sinkId.Uuid())
		require.NoError(t, err)
		require.Equal(t, map[string]string{LabelReconcile: "", LabelGc: "run"}, got.Labels)

		_, err = f.core.Sink().Reconcile(as(f.node), api.SinkReconcileRequest_builder{Ref: ref, Full: true}.Build())
		require.NoError(t, err)
		require.NoError(t, s.served(t.Context(), sk, LabelReconcile, nil), "the one asked for before")
		got, err = f.core.d.Ent.Sink.Get(t.Context(), f.sinkId.Uuid())
		require.NoError(t, err)
		require.Equal(t, "full", got.Labels[LabelReconcile])
	})
}
