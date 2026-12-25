package core

import (
	"context"
	"database/sql"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/z"
	"github.com/protobuf-orm/ent/dialect"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/attempt"
)

// onAccept and onCap run a test on SQLite, and on PostgreSQL where
// SHALE_E2E_DB_DSN names one.
func onAccept(t *testing.T, run func(t *testing.T, f *acceptFixture)) {
	t.Run("SQLite", func(t *testing.T) { run(t, newAcceptFixture(t)) })
	t.Run("PostgreSQL", func(t *testing.T) { run(t, newAcceptFixtureOn(t, pgConfig(t))) })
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
	records []*api.LaminaStored
}

func (n *auditNode) SetSinkState(context.Context, *api.NodeSetSinkStateRequest) (*api.NodeSetSinkStateResponse, error) {
	n.once.Do(func() { close(n.told) })

	return &api.NodeSetSinkStateResponse{}, nil
}

func (n *auditNode) Gc(ctx context.Context, _ *api.NodeGcRequest) (*api.NodeGcResponse, error) {
	n.mu.Lock()
	n.gcs++
	n.mu.Unlock()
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

func (n *auditNode) SetDates(context.Context, *api.NodeSetDatesRequest) (*api.NodeSetDatesResponse, error) {
	return &api.NodeSetDatesResponse{}, nil
}

func (n *auditNode) Reconcile(_ *api.NodeReconcileRequest, out grpc.ServerStreamingServer[api.NodeReconcileResponse]) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, r := range n.records {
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
