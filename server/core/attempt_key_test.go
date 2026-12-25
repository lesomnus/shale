package core

import (
	"context"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
	"github.com/lesomnus/shale/internal/token"
)

// straddling moves the fixture to a source's slot that begins in one hour and
// whose first segment begins in the next.
func (f *capFixture) straddling() (src *api.Source, slot, start time.Time) {
	f.t.Helper()
	for f.now = f.now.Truncate(time.Hour); f.now.Year() < 2030; f.now = f.now.Add(time.Hour) {
		for _, src := range f.srcs {
			if slot, past := f.slot(src), f.now.Sub(f.slot(src)); past > 500*time.Millisecond && past < 3*time.Second {
				require.NoError(f.t, f.client.Node.Update().SetDateSeen(f.now).Exec(f.t.Context()))

				return src, slot, f.now.Add(500 * time.Millisecond)
			}
		}
	}
	f.t.Fatal("no slot straddles an hour")

	return nil, slot, start
}

// claimed are the keys an allocation gives each attempt, checked to be what
// its token names.
func claimed(t *testing.T, al *api.Allocation) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, c := range al.GetCandidates() {
		claims, err := token.Parse(c.GetToken())
		require.NoError(t, err)
		require.Equal(t, c.GetLaminaKey(), claims.GetLaminaKey())
		out[string(c.GetAttemptId())] = c.GetLaminaKey()
	}

	return out
}

// An attempt has one key for as long as it lives: a renewed token is "at the
// same key" (§12.1), whichever start a call names on whichever side of the
// hour, and the attempts of a reallocation keep theirs too.
func TestAuditAttemptKeepsItsKey(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src, slot, start := f.straddling()
		ahead, err := f.allocateOne(src, slot)
		require.NoError(t, err)
		keys := claimed(t, ahead)
		require.Len(t, keys, Candidates)
		al, err := f.allocateOne(src, start)
		require.NoError(t, err)
		require.Equal(t, ahead.GetLaminaId(), al.GetLaminaId())
		require.Equal(t, keys, claimed(t, al))

		f.now = f.now.Add(5 * time.Minute)
		renewed, err := f.core.Lamina().Renew(f.ctx, api.LaminaRenewRequest_builder{
			Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: al.GetCandidates()[0].GetAttemptId()}.Build(),
		}.Build())
		require.NoError(t, err)
		require.Equal(t, keys, claimed(t, renewed))
		for id, key := range keys {
			row, err := f.sink.Attempt().Get(t.Context(), api.AttemptGetRequest_builder{Ref: api.AttemptRef_builder{Id: []byte(id)}.Build()}.Build())
			require.NoError(t, err)
			require.Equal(t, key, row.GetLaminaKey())
		}

		// A fourth attempt, once the lamina's start moved past the hour.
		f.commits(al, 0, start, 4096, true)
		more, err := f.reallocate(al)
		require.NoError(t, err)
		once := claimed(t, more)
		again, err := f.allocateOne(src, start)
		require.NoError(t, err)
		require.Equal(t, once, claimed(t, again))
	})
}

// A renewal is of the lamina it names, also when the slot has a later one
// within a keyframe interval of it.
func TestRenewIsOfTheLaminaItNames(t *testing.T) {
	f := newCapFixture(t)
	src := f.srcs[0]
	at := f.slot(src)
	first, err := f.allocateOne(src, at)
	require.NoError(t, err)
	second, err := f.core.Lamina().Allocate(f.ctx, api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(at.Add(time.Second)), After: api.LaminaRef_builder{Id: first.GetLaminaId()}.Build(),
	}.Build())
	require.NoError(t, err)
	require.NotEqual(t, first.GetLaminaId(), second.GetLaminaId())
	renewed, err := f.core.Lamina().Renew(f.ctx, api.LaminaRenewRequest_builder{
		Ref: api.LaminaRef_builder{Id: first.GetLaminaId()}.Build(), Attempt: api.AttemptRef_builder{Id: first.GetCandidates()[0].GetAttemptId()}.Build(),
	}.Build())
	require.NoError(t, err)
	require.Equal(t, first.GetLaminaId(), renewed.GetLaminaId())
	require.Equal(t, claimed(t, first), claimed(t, renewed))
}

// deleteControl is a node's control API that has the files it is given, and
// keeps the keys it was told to delete.
type deleteControl struct {
	api.NodeControlClient
	files   map[string]bool
	deleted []string
}

func (c *deleteControl) Delete(_ context.Context, req *api.NodeDeleteRequest, _ ...grpc.CallOption) (*api.NodeDeleteResponse, error) {
	var out []*api.NodeDeleteResponse_Key
	for _, key := range req.GetKeys() {
		result := api.DeleteResult_DELETE_RESULT_ABSENT
		if c.files[key] {
			result = api.DeleteResult_DELETE_RESULT_DELETED
			delete(c.files, key)
			c.deleted = append(c.deleted, key)
		}
		out = append(out, api.NodeDeleteResponse_Key_builder{Key: key, Result: result}.Build())
	}

	return api.NodeDeleteResponse_builder{Keys: out}.Build(), nil
}

// "Delete now" unlinks every file the CP knows for the lamina, duplicates
// among them (§20.3), on either side of an hour. The rows of a control plane
// from before the attempt's key was kept have none: its file is found all
// the same, and a duplicate is not taken for gone while its file may be at
// a key that was not asked.
func TestAuditDeleteNowFindsTheDuplicate(t *testing.T) {
	for name, old := range map[string]bool{"kept": false, "before the column": true} {
		t.Run(name, func(t *testing.T) {
			onCap(t, func(t *testing.T, f *capFixture) {
				src, slot, start := f.straddling()
				al, err := f.allocateOne(src, slot)
				require.NoError(t, err)
				f.commits(al, 0, start, 100, false)
				f.commits(al, 1, start, 100, false)
				if old {
					f.keyless()
				}
				_, err = f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{
					Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), DeleteNow: true, Reason: "a privacy request",
				}.Build())
				require.NoError(t, err)

				dup := al.GetCandidates()[1]
				sk, err := f.client.Sink.Get(t.Context(), mustId(dup.GetSinkId()).Uuid())
				require.NoError(t, err)
				c := &deleteControl{files: map[string]bool{dup.GetLaminaKey(): true}}
				d := NewDirectives(f.core.d)
				require.NoError(t, d.deletes(t.Context(), c, mustId(dup.GetNodeId()), sk, f.now, false))
				require.Equal(t, []string{dup.GetLaminaKey()}, c.deleted)
				require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attemptState(dup.GetAttemptId()), "the node's event says it is gone")

				// Its event is lost: asked again, every key is absent.
				require.NoError(t, d.deletes(t.Context(), c, mustId(dup.GetNodeId()), sk, f.now.Add(2*resendAfter), false))
				require.Equal(t, api.AttemptState_ATTEMPT_STATE_ABANDONED, f.attemptState(dup.GetAttemptId()))
			})
		})
	}
}

// A duplicate a delete now of the control plane before asked for at the wrong
// key was taken for gone. A rebuild of the index (§29) finds its file, and it
// is deleted as it should have been.
func TestRebuildFindsTheDuplicateTakenForGone(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src, slot, start := f.straddling()
		al, err := f.allocateOne(src, slot)
		require.NoError(t, err)
		f.commits(al, 0, start, 100, false)
		f.commits(al, 1, start, 100, false)
		f.keyless()
		_, err = f.core.Lamina().Reschedule(f.ctx, api.LaminaRescheduleRequest_builder{
			Ref: api.LaminaRef_builder{Id: al.GetLaminaId()}.Build(), DeleteNow: true, Reason: "a privacy request",
		}.Build())
		require.NoError(t, err)
		dup := al.GetCandidates()[1]
		require.NoError(t, f.client.Attempt.UpdateOneId(mustId(dup.GetAttemptId()).Uuid()).SetState(int32(api.AttemptState_ATTEMPT_STATE_ABANDONED)).Exec(t.Context()))
		require.NoError(t, f.client.Lamina.UpdateOneId(mustId(al.GetLaminaId()).Uuid()).SetState(int32(api.LaminaState_LAMINA_STATE_DELETED)).Exec(t.Context()))

		sk, err := f.client.Sink.Get(t.Context(), mustId(dup.GetSinkId()).Uuid())
		require.NoError(t, err)
		_, client := (&auditNode{records: []*api.LaminaStored{api.LaminaStored_builder{
			LaminaId: al.GetLaminaId(), AttemptId: dup.GetAttemptId(), SinkId: dup.GetSinkId(), LaminaKey: dup.GetLaminaKey(), Size: 100, DateStarted: timestamppb.New(start),
		}.Build()}}).serve(t)
		d := NewDirectives(f.core.d)
		require.NoError(t, d.reconcile(t.Context(), client, mustId(dup.GetNodeId()), sk, true, f.now))
		require.Equal(t, api.LaminaState_LAMINA_STATE_DELETED, f.row(al).GetState())
		c := &deleteControl{files: map[string]bool{dup.GetLaminaKey(): true}}
		require.NoError(t, d.deletes(t.Context(), c, mustId(dup.GetNodeId()), sk, f.now, false))
		require.Equal(t, []string{dup.GetLaminaKey()}, c.deleted)
	})
}

// keyless makes every attempt a row from before the column.
func (f *capFixture) keyless() {
	f.t.Helper()
	require.NoError(f.t, f.client.Attempt.Update().SetLaminaKey("").Exec(f.t.Context()))
}

// An open attempt from before the column is answered at the key the old
// control plane gave it, and the node's word about where a file is reaches
// its row: with the stored event, with one told again, and when the file
// that was the lamina's is replaced.
func TestAttemptFromBeforeTheColumn(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src, slot, start := f.straddling()
		al, err := f.allocateOne(src, slot)
		require.NoError(t, err)
		f.keyless()
		again, err := f.allocateOne(src, start)
		require.NoError(t, err)
		require.Equal(t, claimed(t, al), claimed(t, again))

		key := func(i int) string {
			v, err := f.sink.Attempt().Get(t.Context(), api.AttemptGetRequest_builder{Ref: api.AttemptRef_builder{Id: al.GetCandidates()[i].GetAttemptId()}.Build()}.Build())
			require.NoError(t, err)
			return v.GetLaminaKey()
		}
		f.commits(al, 0, start, 100, true)
		require.Equal(t, al.GetCandidates()[0].GetLaminaKey(), key(0))
		f.keyless()
		f.commits(al, 0, start, 100, true)
		require.Equal(t, al.GetCandidates()[0].GetLaminaKey(), key(0), "told again")
		f.keyless()
		f.commits(al, 1, start, 200, false)
		require.Equal(t, api.AttemptState_ATTEMPT_STATE_DUPLICATE, f.attemptState(al.GetCandidates()[0].GetAttemptId()))
		require.Equal(t, al.GetCandidates()[0].GetLaminaKey(), key(0), "replaced")
	})
}

// What the camera delivered before the producer restarted is on a node, as
// an incomplete lamina, and stays findable beside the segment after it, with
// the gap between them (§15).
func TestAuditRestartKeepsTheFootageBeforeIt(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src := f.srcs[0]
		first := f.slot(src)
		before, err := f.allocateOne(src, first)
		require.NoError(t, err)
		f.now = first.Add(45 * time.Second)
		again := first.Add(45 * time.Second)

		// The look-ahead does not offer the restarted producer the slot's
		// lamina, nor a second one.
		ahead, err := f.core.Set().Allocate(f.ctx, api.SetAllocateRequest_builder{Ref: api.SetRef_builder{Id: f.set.GetId()}.Build()}.Build())
		require.NoError(t, err)
		require.NotEmpty(t, ahead.GetAllocations())
		for _, al := range ahead.GetAllocations() {
			require.NotEqual(t, before.GetLaminaId(), al.GetLaminaId())
			if string(al.GetSourceId()) == string(src.GetId()) {
				require.True(t, al.GetDateStarted().AsTime().After(f.now), "only slots to come: %s", al.GetDateStarted().AsTime())
			}
		}

		after, err := f.allocateOne(src, again)
		require.NoError(t, err)
		require.NotEqual(t, before.GetLaminaId(), after.GetLaminaId())
		retried, err := f.allocateOne(src, again)
		require.NoError(t, err)
		require.Equal(t, after.GetLaminaId(), retried.GetLaminaId(), "the same segment asked for again is one lamina")

		// The abandon rule finalizes the first part, before or after the
		// second is stored; some of it, at the source's rate.
		f.commits(after, 1, again, 10<<20, false)
		f.commits(before, 0, first, 5<<20, true)
		rows, err := f.client.Lamina.Query().Where(lamina.SourceIdEQ(mustId(src.GetId()).Uuid()), lamina.StateEQ(int32(api.LaminaState_LAMINA_STATE_COMMITTED))).Order(lamina.ByDateStarted()).All(t.Context())
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.True(t, rows[0].DateStarted.Equal(first) && rows[0].Incomplete)
		require.True(t, rows[1].DateStarted.Equal(again) && !rows[1].Incomplete)
		n, err := f.client.Attempt.Query().Where(attempt.StateEQ(int32(api.AttemptState_ATTEMPT_STATE_DUPLICATE))).Count(t.Context())
		require.NoError(t, err)
		require.Zero(t, n, "nothing is put away")

		tl, err := f.core.Lamina().Timeline(f.ctx, api.LaminaTimelineRequest_builder{
			Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateFrom: timestamppb.New(first), DateTo: timestamppb.New(again.Add(time.Second)),
		}.Build())
		require.NoError(t, err)
		shown := tl.GetSources()[0]
		require.Len(t, shown.GetLaminae(), 2)
		require.Equal(t, before.GetLaminaId(), shown.GetLaminae()[0].GetLaminaId())
		require.Equal(t, after.GetLaminaId(), shown.GetLaminae()[1].GetLaminaId())
		require.Len(t, shown.GetGaps(), 1)
		require.True(t, shown.GetGaps()[0].GetDateFrom().AsTime().After(first))
		require.True(t, shown.GetGaps()[0].GetDateTo().AsTime().Equal(again))
	})
}

// A segment that names the lamina it was given keeps it, however late in the
// slot it began (a camera back half a minute into a slot whose allocation was
// fetched ahead); one that does not is taken for another segment.
func TestSegmentAskedForAgainNamesItsLamina(t *testing.T) {
	f := newCapFixture(t)
	src := f.srcs[0]
	slot := f.slot(src)
	ahead, err := f.allocateOne(src, slot)
	require.NoError(t, err)
	late := slot.Add(30 * time.Second)
	f.now = late
	ask := func(source *api.Source, mine, after []byte) []byte {
		req := api.LaminaAllocateRequest_builder{Source: api.SourceRef_builder{Id: source.GetId()}.Build(), DateStarted: timestamppb.New(late), Lamina: api.LaminaRef_builder{Id: mine}.Build()}
		if after != nil {
			req.After = api.LaminaRef_builder{Id: after}.Build()
		}
		al, err := f.core.Lamina().Allocate(f.ctx, req.Build())
		require.NoError(t, err)
		require.NotEmpty(t, al.GetCandidates())
		return al.GetLaminaId()
	}
	require.Equal(t, ahead.GetLaminaId(), ask(src, ahead.GetLaminaId(), nil))
	require.NotEqual(t, ahead.GetLaminaId(), ask(f.srcs[1], ahead.GetLaminaId(), nil), "another source's is not answered")
	require.NotEqual(t, ahead.GetLaminaId(), ask(src, pdid.New(DomLamina).Bytes(), nil), "nor one that is gone")
	require.NotEqual(t, ahead.GetLaminaId(), ask(src, ahead.GetLaminaId(), ahead.GetLaminaId()), "`after` says it is another segment's")
}
