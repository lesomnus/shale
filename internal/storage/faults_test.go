package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

// CRITICAL is where the sink's free space is, and not what a round once found
// (§21.1): it is over once there is room, whether GC made it or not.
func TestCriticalSinkRecovers(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	free := func(ratio float64) {
		s.mu.Lock()
		s.reserved = s.Capacity - int64(ratio*float64(s.Capacity))
		s.mu.Unlock()
	}
	gc := func() {
		for _, force := range []bool{false, true} {
			_, err := tn.n.gcRound(t.Context(), s, api.GcReason_GC_REASON_PRESSURE, force)
			require.NoError(t, err)
		}
	}
	free(0.04)
	require.Equal(t, api.Pressure_PRESSURE_RECLAIM, s.Pressure())
	require.True(t, s.AcceptsWrites())
	free(0.02)
	gc()
	require.Equal(t, api.Pressure_PRESSURE_CRITICAL, s.Pressure())
	require.False(t, s.AcceptsWrites())
	free(0.04)
	gc()
	require.Equal(t, api.Pressure_PRESSURE_CRITICAL, s.Pressure(), "not back and forth at the edge")
	free(0.06)
	require.Equal(t, api.Pressure_PRESSURE_NORMAL, s.Pressure())
	require.True(t, s.AcceptsWrites())
	free(0.04)
	require.Equal(t, api.Pressure_PRESSURE_RECLAIM, s.Pressure())
}
