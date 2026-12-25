package core

import (
	"context"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
)

// A node that is still scanning answers a reconciliation Unavailable
// (§29). That is "not yet" for the sink: the node's other directives go
// on, the sink is asked again after a pause, and what it is asked for
// begins where the last one that was done did. Before, the first such
// answer ended the pass, for every sink of the node.
func TestReconcileNotYet(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		last := f.reconciled(6 * time.Hour)
		lost, _ := f.committed(f.srcs[0], 5*time.Hour)
		f.refuse("Reconcile", codes.Unavailable)

		f.once()
		require.Equal(t, len(f.sinks), f.node.rounds(), "every sink's GC round was run")
		require.Len(t, f.asked(), len(f.sinks), "and every sink asked")
		require.Zero(t, f.s.Reconciled)
		for i := range f.sinks {
			require.WithinDuration(t, last, *f.sinkRow(i).DateReconciled, time.Millisecond)
		}

		f.once()
		require.Empty(t, f.asked(), "not before its pause has passed")
		require.Equal(t, 2*len(f.sinks), f.node.states, "a node that answers so may have restarted, and is told its sinks' state again")
		f.now = f.now.Add(2 * time.Second)
		f.once()
		require.Len(t, f.asked(), len(f.sinks))
		f.now = f.now.Add(2 * time.Second)
		f.once()
		require.Empty(t, f.asked(), "the pause grows")

		f.answer()
		f.now = f.now.Add(2 * time.Second)
		f.once()
		asked := f.asked()
		require.Len(t, asked, len(f.sinks), "owed still, though the node did not go down and the day is not over")
		require.WithinDuration(t, last.Add(-reconcileMargin), asked[0].GetDateSince().AsTime(), time.Millisecond)
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.laminaRow(t, lost).GetState())
		require.WithinDuration(t, f.now, *f.sinkRow(0).DateReconciled, time.Millisecond)
		f.now = f.now.Add(time.Hour)
		f.once()
		require.Empty(t, f.asked())
	})
}

// A record the store could not take leaves the reconciliation undone: what
// was not learned is asked for again. One refused for what it says does not.
func TestReconcileTheStoreRefused(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		last := f.reconciled(6 * time.Hour)
		lost, ev := f.committed(f.srcs[0], 5*time.Hour)
		f.core.d.eventTried = func(context.Context, *api.Event) error { return deadlock }
		f.once()
		require.WithinDuration(t, last, *f.sinkRow(0).DateReconciled, time.Millisecond)
		require.WithinDuration(t, f.now, *f.sinkRow(1).DateReconciled, time.Millisecond, "the other sinks are reconciled")
		require.Equal(t, api.LaminaState_LAMINA_STATE_PENDING, f.laminaRow(t, lost).GetState())

		f.core.d.eventTried = nil
		bad := auditStoredUnknown(ev.GetStored())
		f.node.with(func() { f.node.records = append([]*api.LaminaStored{bad}, f.node.records...) })
		f.now = f.now.Add(2 * time.Second)
		f.once()
		require.WithinDuration(t, f.now, *f.sinkRow(0).DateReconciled, time.Millisecond)
		require.Equal(t, api.LaminaState_LAMINA_STATE_COMMITTED, f.laminaRow(t, lost).GetState())
	})
}

// auditStoredUnknown is a file of a lamina nobody knows, with no record.
func auditStoredUnknown(of *api.LaminaStored) *api.LaminaStored {
	return api.LaminaStored_builder{
		LaminaId: pdid.New(DomLamina).Bytes(), AttemptId: pdid.New(DomAttempt).Bytes(),
		SinkId: of.GetSinkId(), LaminaKey: "unknown", DateCommitted: of.GetDateCommitted(),
	}.Build()
}

// A node answers new dates Unavailable while a file of them has a writer
// (§20.3): they are owed still, and nothing else waits for them. Before, the
// answer ended the node's pass.
func TestDatesNotYet(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		ref, ev := f.committed(f.srcs[0], time.Minute)
		f.push(ev)
		until := timestamppb.New(f.now.Add(365 * 24 * time.Hour))
		_, err := f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{Ref: ref, DateExpired: until, DateDeleted: until, Reason: "an incident"}.Build())
		require.NoError(t, err)
		f.refuse("SetDates", codes.Unavailable)

		f.once()
		require.False(t, f.laminaRow(t, ref).GetDatesSynced())
		require.Equal(t, len(f.sinks), f.node.rounds(), "the GC rounds were run")
		require.Len(t, f.asked(), len(f.sinks), "and the sinks reconciled")
		require.Equal(t, 1, f.node.dated)
		f.once()
		require.Equal(t, 1, f.node.dated, "not before its pause has passed")

		f.answer()
		f.now = f.now.Add(2 * time.Second)
		f.once()
		require.Equal(t, 2, f.node.dated)
		require.True(t, f.laminaRow(t, ref).GetDatesSynced())
	})
}

// A GC round asked for on a sink whose disk is not there is "not yet" too.
func TestGcNotYet(t *testing.T) {
	onTold(t, func(t *testing.T, f *toldFixture) {
		f.refuse("Gc", codes.Unavailable)
		f.once()
		require.Equal(t, len(f.sinks), f.node.rounds())
		require.Len(t, f.asked(), len(f.sinks))
		require.Equal(t, "run", f.sinkRow(0).Labels[LabelGc], "still asked for")
		f.answer()
		f.now = f.now.Add(2 * time.Second)
		f.once()
		require.Empty(t, f.sinkRow(0).Labels[LabelGc])
	})
}
