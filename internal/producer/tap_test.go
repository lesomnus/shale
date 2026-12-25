package producer

import (
	"bytes"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
)

// The tee under a saturated uplink (§39.6): when the relay stream cannot
// take the bytes, the tap drops them and counts, and the capture loop that
// feeds it never waits, so the recording is what keeps flowing.
func TestTapDropsRatherThanBlocks(t *testing.T) {
	b, err := os.ReadFile("testdata/av.mp4")
	require.NoError(t, err)
	p := &Producer{cfg: Config{}, log: slog.Default()}
	l := newRelayLink(p)
	id := pdid.New(pdid.Domain(23))
	s := &source{cfg: SourceConfig{Alias: "door"}, row: api.Source_builder{Id: id.Bytes()}.Build()}
	l.start(id)

	// Nobody reads l.send: the relay stream is stuck. The recording plays
	// twenty times through the tap, hundreds of fragments past the queue.
	began := time.Now()
	frags := 0
	for i := 0; i < 20; i++ {
		r := NewMP4Reader(bytes.NewReader(b))
		var f Frame
		for r.Next(&f) == nil {
			l.feed(s, &f, r.Init())
			if f.Kind == FrameData {
				frags++
			}
		}
	}
	took := time.Since(began)

	l.mu.Lock()
	dropped, waiting := l.dropped, l.backlogs[id].n
	l.mu.Unlock()
	require.Equal(t, waiting, len(l.send))
	// An init segment a round is let past the bound.
	require.GreaterOrEqual(t, waiting, sendQueue, "the queue is full")
	require.LessOrEqual(t, waiting, sendQueue+20)
	require.Greater(t, dropped, int64(0), "fragments were dropped")
	require.Less(t, took, 2*time.Second, "%d fragments through the tap took %s: the tap held the capture loop", frags, took)
}
