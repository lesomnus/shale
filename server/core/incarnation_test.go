package core

import (
	"testing"
	"time"

	"github.com/protobuf-orm/ent/dialect/sql"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent/attempt"
	"github.com/lesomnus/shale/internal/ent/lamina"
)

// asks is a producer that has run for `up` asking for a segment of `src`
// beginning at `at`. What it makes is made at the fixture's now.
func (f *capFixture) asks(src *api.Source, at time.Time, up time.Duration, mine []byte) (*api.Allocation, error) {
	f.t.Helper()
	req := api.LaminaAllocateRequest_builder{
		Source: api.SourceRef_builder{Id: src.GetId()}.Build(), DateStarted: timestamppb.New(at), UptimeMs: up.Milliseconds(),
	}
	if mine != nil {
		req.Lamina = api.LaminaRef_builder{Id: mine}.Build()
	}
	al, err := f.core.Lamina().Allocate(f.ctx, req.Build())
	f.made()
	return al, err
}

// made dates the rows made since by the fixture's clock, which the database
// does by its own.
func (f *capFixture) made() {
	f.t.Helper()
	real := time.Now().Add(-time.Hour)
	require.False(f.t, f.now.After(real), "the fixture's clock is behind")
	for _, table := range []string{lamina.Table, attempt.Table} {
		q, args := sql.Dialect(f.core.d.Drv.Dialect()).Update(table).
			Set(lamina.FieldDateCreated, f.now.UTC()).Where(sql.GT(lamina.FieldDateCreated, real.UTC())).Query()
		require.NoError(f.t, f.core.d.Drv.Exec(f.t.Context(), q, args, nil))
	}
}

// A producer that keeps crashing is answered a lamina each time it comes
// back (§12.1): the attempts of the processes before it are nobody's to
// finish, and before it said how long it had run they used up the cap within
// the lifetime of a token, after which its cameras recorded nothing.
func TestCrashLoopDoesNotUseUpTheCap(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src := f.srcs[0]
		f.now = f.slot(src)
		for k := range 60 {
			f.now = f.now.Add(7 * time.Second)
			al, err := f.asks(src, f.now, time.Second, nil)
			require.NoError(t, err, "restart %d", k)
			require.Len(t, al.GetCandidates(), Candidates)
		}
		require.Greater(t, f.open(src), 2*openAttemptCap(DefaultBounds(), DefaultHorizon, capSegment), "they are open all the same")

		// One process is capped as ever.
		began := f.now
		var err error
		for range 60 {
			f.now = f.now.Add(7 * time.Second)
			if _, err = f.asks(src, f.now, f.now.Sub(began), nil); err != nil {
				break
			}
		}
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	})
}

// A producer back within seconds gets a lamina of its own (§15), and does not
// have to meet the bytes of the one before it on a node to know: that node
// may be out of reach just then, and the next candidate has none of them.
func TestRestartWithinSecondsGetsItsOwnLamina(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src := f.srcs[0]
		first := f.slot(src)
		f.now = first
		before, err := f.asks(src, first, time.Hour, nil)
		require.NoError(t, err)

		f.now = first.Add(2 * time.Second)
		up := 500 * time.Millisecond
		ahead, err := f.core.Set().Allocate(f.ctx, api.SetAllocateRequest_builder{Ref: api.SetRef_builder{Id: f.set.GetId()}.Build(), UptimeMs: up.Milliseconds()}.Build())
		require.NoError(t, err)
		f.made()
		for _, al := range ahead.GetAllocations() {
			require.NotEqual(t, before.GetLaminaId(), al.GetLaminaId())
		}
		after, err := f.asks(src, f.now, up, nil)
		require.NoError(t, err)
		require.NotEqual(t, before.GetLaminaId(), after.GetLaminaId())

		// Asked again, by name or not, it is the same one.
		at := f.now
		f.now = f.now.Add(time.Second)
		for _, mine := range [][]byte{nil, after.GetLaminaId()} {
			again, err := f.asks(src, at, up+time.Second, mine)
			require.NoError(t, err)
			require.Equal(t, after.GetLaminaId(), again.GetLaminaId())
		}
		// What was fetched ahead for a slot still to come holds nothing, and is
		// this process's as well as the last one's.
		next := first.Add(capSegment)
		a, err := f.asks(src, next, time.Hour, nil)
		require.NoError(t, err)
		f.now = f.now.Add(time.Second)
		b, err := f.asks(src, next, 100*time.Millisecond, nil)
		require.NoError(t, err)
		require.Equal(t, a.GetLaminaId(), b.GetLaminaId())
	})
}

// A producer that says of every call that it has just started is not let off
// the open-attempt cap (§12.1): what it left is another process's only as
// often as a process can have started since (#431).
func TestShortUptimeDoesNotEscapeTheCap(t *testing.T) {
	onCap(t, func(t *testing.T, f *capFixture) {
		src := f.srcs[0]
		began := f.slot(src)
		f.now = began
		limit := 2 * openAttemptCap(DefaultBounds(), DefaultHorizon, capSegment)
		var err error
		n := 0
		for ; n < 200 && err == nil; n++ {
			// Every one a segment of its own, as far as the starts tell.
			f.now = f.now.Add(200 * time.Millisecond)
			_, err = f.asks(src, f.now, time.Millisecond, nil)
		}
		require.Equal(t, codes.ResourceExhausted, status.Code(err), "after %d", n)
		require.LessOrEqual(t, f.open(src), limit+Candidates*(2+int(f.now.Sub(began)/restartEvery)))
	})
}
