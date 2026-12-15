package producer

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/fmp4"
)

// A capture's fragmented MP4, cut (§38.1, §38.2): the recording through the
// MP4 reader and the cutter, as a capture's stdout goes. Every lamina is
// the init segment, then fragments from one that begins with a keyframe,
// then the index of its key fragments; together they hold every fragment
// once, in order.
func TestCutterMP4(t *testing.T) {
	b, err := os.ReadFile("testdata/av.mp4")
	require.NoError(t, err)

	// The clock is the recording's own: the video's decode time, from a
	// whole second, so the 2 s slots fall on its keyframes.
	t0 := time.Date(2026, 9, 21, 7, 0, 0, 0, time.UTC)
	clock := t0
	var prefix []byte
	var out []*Segment
	c := &Cutter{
		Schedule: func() Schedule { return Schedule{Duration: 2 * time.Second, Ceiling: 1 << 30} },
		Now:      func() time.Time { return clock },
		Prefix:   func() []byte { return prefix },
		OnPrefix: func(b []byte) { prefix = b },
		Out:      func(s *Segment) { out = append(out, s) },
	}

	r := NewMP4Reader(bytes.NewReader(b))
	var frags [][]byte
	keys := 0
	first := int64(-1)
	for {
		var f Frame
		err := r.Next(&f)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if f.Kind == FrameData {
			frags = append(frags, f.Payload)
			if f.Frames > 0 {
				if first < 0 {
					first = f.Ticks
				}
				ts := int64(r.Init().Video().Timescale)
				clock = t0.Add(time.Duration((f.Ticks - first) * int64(time.Second) / ts))
			}
			if f.Key {
				keys++
			}
		}
		c.Feed(&f)
	}
	c.Stop()

	init := r.Init()
	require.NotNil(t, init)
	video := init.Video()
	require.NotNil(t, video)
	require.Equal(t, 3, keys, "6 s with a keyframe every 2 s")
	require.Len(t, out, keys, "one lamina from each keyframe")
	require.True(t, out[len(out)-1].Stopped)

	var got [][]byte
	for i, seg := range out {
		lamina := seg.Bytes()
		require.True(t, bytes.HasPrefix(lamina, init.Bytes), "lamina %d starts with the init segment", i)

		units := fmp4.NewReader(bytes.NewReader(lamina))
		u, err := units.Next()
		require.NoError(t, err)
		require.NotNil(t, u.Init, "lamina %d: the init segment first", i)
		var mine []*fmp4.Fragment
		for {
			u, err := units.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.NotNil(t, u.Frag)
			mine = append(mine, u.Frag)
			got = append(got, u.Frag.Bytes)
		}
		require.NotEmpty(t, mine)
		require.True(t, mine[0].Key(init), "lamina %d starts at a keyframe", i)

		// The index: found from the last 16 bytes, for the video track, and
		// every entry a key fragment's moof in this lamina.
		n := fmp4.MfraSize(lamina)
		require.Positive(t, n, "lamina %d ends with its index", i)
		track, idx, err := fmp4.ParseMfra(lamina[len(lamina)-n:])
		require.NoError(t, err)
		require.Equal(t, video.ID, track)
		require.Len(t, idx, 1, "one keyframe in each 2 s lamina")
		require.Equal(t, int64(len(init.Bytes)), idx[0].Offset, "the first fragment, right after the init segment")
		require.Equal(t, "moof", string(lamina[idx[0].Offset+4:idx[0].Offset+8]))
		require.Equal(t, mine[0].Traf(video.ID).Time, idx[0].Time)
	}
	require.Equal(t, frags, got, "every fragment once, in order")
}

func TestCutterMP4FormatChange(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is needed to encode and decode the format change")
	}

	record := func(size string) (*fmp4.Init, []*fmp4.Fragment) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), ffmpeg, "-nostdin", "-v", "error",
			"-f", "lavfi", "-i", "testsrc2=size="+size+":rate=10", "-t", "2.2",
			"-an", "-c:v", "libx264", "-threads", "1", "-g", "10", "-bf", "0", "-sc_threshold", "0",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof", "-frag_duration", "200000",
			"-f", "mp4", "pipe:1")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		b, err := cmd.Output()
		require.NoError(t, err, "%s", stderr.String())
		r := fmp4.NewReader(bytes.NewReader(b))
		u, err := r.Next()
		require.NoError(t, err)
		require.NotNil(t, u.Init)
		var fragments []*fmp4.Fragment
		for {
			next, err := r.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.NotNil(t, next.Frag)
			fragments = append(fragments, next.Frag)
		}
		require.GreaterOrEqual(t, len(fragments), 3)
		require.True(t, fragments[0].Key(u.Init))
		require.False(t, fragments[1].Key(u.Init))
		return u.Init, fragments
	}

	landscape, before := record("96x64")
	portrait, after := record("64x96")
	var nextKey *fmp4.Fragment
	for _, frag := range after[2:] {
		if frag.Key(portrait) {
			nextKey = frag
			break
		}
	}
	require.NotNil(t, nextKey)

	// Change only the movie creation time. The new init describes the same tracks.
	compatible := bytes.Clone(landscape.Bytes)
	moov, ok := fmp4.Find(compatible, "moov")
	require.True(t, ok)
	mp := moov.Payload(compatible)
	mvhd, ok := fmp4.Find(mp, "mvhd")
	require.True(t, ok)
	mvhd.Payload(mp)[7] ^= 1

	t0 := time.Date(2026, 9, 21, 7, 0, 0, 0, time.UTC)
	clock := t0
	var prefix []byte
	var out []*Segment
	c := &Cutter{
		Schedule: func() Schedule { return Schedule{Duration: time.Minute, Ceiling: 1 << 30} },
		Now:      func() time.Time { return clock },
		Prefix:   func() []byte { return prefix },
		OnPrefix: func(b []byte) { prefix = b },
		Out:      func(s *Segment) { out = append(out, s) },
	}
	input := bytes.Join([][]byte{
		landscape.Bytes, before[0].Bytes, compatible, before[1].Bytes,
		portrait.Bytes, after[1].Bytes, nextKey.Bytes,
	}, nil)
	r := NewMP4Reader(bytes.NewReader(input))
	feed := func(count int) {
		t.Helper()
		var f Frame
		for range count {
			require.NoError(t, r.Next(&f))
			c.Feed(&f)
			clock = clock.Add(time.Second)
		}
	}

	feed(4)
	require.Empty(t, out, "compatible init keeps the open lamina")
	require.NotNil(t, c.Current())
	changedAt := clock
	feed(1)
	require.Len(t, out, 1)
	require.Equal(t, changedAt, out[0].Ended)
	require.Nil(t, c.Current())
	feed(1)
	require.Nil(t, c.Current(), "a non-key fragment cannot open the new lamina")
	startedAt := clock
	feed(1)
	require.NotNil(t, c.Current())
	require.Equal(t, startedAt, c.Current().Started)
	c.Stop()
	require.Len(t, out, 2)
	require.Equal(t, out[0].Slot, out[1].Slot)

	want := [][]byte{
		bytes.Join([][]byte{landscape.Bytes, before[0].Bytes, before[1].Bytes}, nil),
		bytes.Join([][]byte{portrait.Bytes, nextKey.Bytes}, nil),
	}
	for i, seg := range out {
		b := seg.Bytes()
		n := fmp4.MfraSize(b)
		require.Positive(t, n)
		require.Equal(t, want[i], b[:len(b)-n])
		cmd := exec.CommandContext(t.Context(), ffmpeg, "-nostdin", "-v", "error", "-xerror",
			"-i", "pipe:0", "-f", "null", "-")
		cmd.Stdin = bytes.NewReader(b)
		log, err := cmd.CombinedOutput()
		require.NoError(t, err, "lamina %d does not decode: %s", i, log)
	}
}
