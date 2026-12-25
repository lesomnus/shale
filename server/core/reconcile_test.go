package core

import (
	"testing"
	"time"

	"github.com/lesomnus/z"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
)

// toldFixture is one node with every sink of the fixture, and what the
// leader tells it.
type toldFixture struct {
	*capFixture
	node *auditNode
	s    *Directives
}

func onTold(t *testing.T, run func(t *testing.T, f *toldFixture)) {
	onCap(t, func(t *testing.T, f *capFixture) {
		ended := make(chan struct{})
		close(ended)
		servers := f.controls(t, ended)
		for i := range f.sinks {
			f.patchSink(i, func(p *api.SinkPatchRequest_builder) {
				p.Node = api.NodeRef_builder{Id: f.nodes[0].Bytes()}.Build()
				p.Labels = map[string]string{LabelGc: "run"}
			})
		}
		run(t, &toldFixture{f, servers[f.nodes[0]], NewDirectives(f.core.d)})
	})
}

func (f *capFixture) patchSink(i int, with func(p *api.SinkPatchRequest_builder)) {
	f.t.Helper()
	p := api.SinkPatchRequest_builder{Ref: api.SinkRef_builder{Id: f.sinks[i].Bytes()}.Build(), DateUpdatedForce: z.Ptr(true)}
	with(&p)
	_, err := f.sink.Sink().Patch(f.t.Context(), p.Build())
	require.NoError(f.t, err)
}

func (f *capFixture) sinkRow(i int) *ent.Sink {
	f.t.Helper()
	sk, err := f.client.Sink.Get(f.t.Context(), f.sinks[i].Uuid())
	require.NoError(f.t, err)

	return sk
}

// reconciled says every sink was last reconciled `ago`.
func (f *capFixture) reconciled(ago time.Duration) time.Time {
	at := f.now.Add(-ago)
	for i := range f.sinks {
		f.patchSink(i, func(p *api.SinkPatchRequest_builder) { p.DateReconciled = timestamppb.New(at) })
	}

	return at
}

// committed is a file of `src` on the first sink, committed `ago`: the node
// has it, and the CP is not told.
func (f *toldFixture) committed(src *api.Source, ago time.Duration) (*api.LaminaRef, *api.Event) {
	f.t.Helper()
	at := f.slot(src)
	al, err := f.allocateOne(src, at)
	require.NoError(f.t, err)
	for i, c := range al.GetCandidates() {
		if mustId(c.GetSinkId()) == f.sinks[0] {
			ev := auditStored(al, i, at, 100, false)
			ev.GetStored().SetDateCommitted(timestamppb.New(f.now.Add(-ago)))
			f.node.with(func() { f.node.records = append(f.node.records, ev.GetStored()) })

			return api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), ev
		}
	}
	f.t.Fatal("the first sink is no candidate")

	return nil, nil
}

func (f *toldFixture) push(ev *api.Event) {
	f.t.Helper()
	f.auditPush(f.nodes[0].Bytes(), ev)
}

func (f *toldFixture) once() {
	f.t.Helper()
	require.NoError(f.t, f.s.Once(f.t.Context()))
}

// asked is what the node was asked to reconcile since the last call of it.
func (f *toldFixture) asked() []*api.NodeReconcileRequest {
	var out []*api.NodeReconcileRequest
	f.node.with(func() { out, f.node.asked = f.node.asked, nil })

	return out
}

func (f *toldFixture) refuse(call string, code codes.Code) {
	f.node.with(func() {
		f.node.refuse = func(c string, _ []byte) error {
			if c != call {
				return nil
			}

			return status.Error(code, "not now")
		}
	})
}

func (f *toldFixture) answer() { f.node.with(func() { f.node.refuse = nil }) }

// An event lost with a node's outbox is learned by the next reconciliation,
// however many commits the CP was told of since (§34.9). Before, a sink was
// asked for what it committed since the newest commit the CP knew, less an
// hour, so a file older than that stayed on disk and off the timeline.
func TestReconcileLearnsACommitOlderThanTheNewest(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		last := f.reconciled(6 * time.Hour)
		lost, _ := f.committed(f.srcs[0], 5*time.Hour)
		_, ev := f.committed(f.srcs[1], 10*time.Minute)
		f.push(ev)

		f.once()
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.laminaRow(t, lost).GetState())
		for _, req := range f.asked() {
			require.WithinDuration(t, last.Add(-reconcileMargin), req.GetDateSince().AsTime(), time.Millisecond)
		}
		require.WithinDuration(t, f.now, *f.sinkRow(0).DateReconciled, time.Millisecond)
	})
}

// A sink that was never reconciled where it is, is asked for everything,
// whatever commits the CP knows of on it.
func TestReconcileNeverDoneIsFull(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		lost, _ := f.committed(f.srcs[0], 90*24*time.Hour)
		_, ev := f.committed(f.srcs[1], 10*time.Minute)
		f.push(ev)

		f.once()
		asked := f.asked()
		require.Len(t, asked, len(f.sinks))
		for _, req := range asked {
			require.Nil(t, req.GetDateSince())
		}
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.laminaRow(t, lost).GetState())
	})
}

// An operator's ordinary request is carried out at once, and asks from the
// last reconciliation as the daily one does; `full` asks for everything.
func TestReconcileAskedFor(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		f.once()
		f.asked()
		last := f.now
		f.now = f.now.Add(time.Minute)
		f.once()
		require.Empty(t, f.asked(), "none is due")

		ref := api.SinkRef_builder{Id: f.sinks[0].Bytes()}.Build()
		_, err := f.core.Sink().Reconcile(f.ctx, api.SinkReconcileRequest_builder{Ref: ref}.Build())
		require.NoError(t, err)
		f.once()
		asked := f.asked()
		require.Len(t, asked, 1)
		require.WithinDuration(t, last.Add(-reconcileMargin), asked[0].GetDateSince().AsTime(), time.Millisecond)

		_, err = f.core.Sink().Reconcile(f.ctx, api.SinkReconcileRequest_builder{Ref: ref, Full: true}.Build())
		require.NoError(t, err)
		f.once()
		asked = f.asked()
		require.Len(t, asked, 1)
		require.Nil(t, asked[0].GetDateSince())
		f.once()
		require.Empty(t, f.asked(), "each is carried out once")
	})
}

// A reconciliation that failed otherwise is not one that was done either.
func TestReconcileFailedDoesNotCount(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		last := f.reconciled(6 * time.Hour)
		f.refuse("Reconcile", codes.Internal)
		f.once()
		require.NotEmpty(t, f.asked())
		for i := range f.sinks {
			require.WithinDuration(t, last, *f.sinkRow(i).DateReconciled, time.Millisecond)
		}
	})
}
