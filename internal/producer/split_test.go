package producer

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera/credential"
	"github.com/lesomnus/shale/internal/fmp4"
)

func needFfmpeg(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg on this host")
	}
}

// stream is what one output of a capture wrote: its init segment and its
// fragments, with when each was whole.
type stream struct {
	mu    sync.Mutex
	init  *fmp4.Init
	frags []*fmp4.Fragment
	at    []time.Time
}

func (s *stream) read(r io.Reader, each func(n int)) {
	fr := fmp4.NewReader(r)
	for {
		u, err := fr.Next()
		if err != nil {
			return
		}
		s.mu.Lock()
		if u.Init != nil {
			s.init, s.frags, s.at = u.Init, nil, nil
		} else {
			s.frags = append(s.frags, u.Frag)
			s.at = append(s.at, time.Now())
		}
		n := len(s.frags)
		s.mu.Unlock()
		if each != nil {
			each(n)
		}
	}
}

// samples are a track's samples of the stream, in order, with their times.
func (s *stream) samples(id uint32) (data [][]byte, times []int64) {
	for _, f := range s.frags {
		tr := f.Traf(id)
		if tr == nil {
			continue
		}
		at := tr.Time
		for _, sm := range tr.Samples {
			data = append(data, f.Bytes[sm.Off:sm.Off+sm.Size])
			times = append(times, at)
			at += int64(sm.Duration)
		}
	}

	return data, times
}

// record runs a capture of src until its recording has n fragments, with or
// without a live output, and answers both.
func record(t *testing.T, src SourceConfig, remux, split bool, n int) (rec, live *stream, c *Capture) {
	t.Helper()
	rec, live = &stream{}, &stream{}
	c = &Capture{
		Ffmpeg: "ffmpeg", Source: src, Log: slog.New(slog.DiscardHandler), Remux: remux,
		Profile: func() (int64, time.Duration) { return 2_000_000, time.Second },
	}
	if split {
		c.Live = func(r io.Reader) { live.read(r, nil) }
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var once sync.Once
	c.Run(ctx, func(r io.Reader) {
		rec.read(r, func(k int) {
			if k == n {
				once.Do(cancel)
			}
		})
	})
	require.GreaterOrEqual(t, len(rec.frags), n, "the capture recorded: %s", c.LastError())
	rec.frags, rec.at = rec.frags[:n], rec.at[:n]

	return rec, live, c
}

func sampleFile(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("testdata", name))
	require.NoError(t, err)

	return "file:" + p
}

// The recording of a capture that has a live output is, byte for byte, the
// one it makes without (§38.1), so its laminae and their index are too; and
// the live output carries the same samples at the same times, a frame or so
// to a fragment (§38.7).
func TestSplitRecordsTheSameBytes(t *testing.T) {
	needFfmpeg(t)
	for _, c := range []struct {
		name  string
		src   SourceConfig
		remux bool
	}{
		{"copy", SourceConfig{Input: sampleFile(t, "aac.mp4"), Format: "h264"}, false},
		{"copy, no audio", SourceConfig{Input: sampleFile(t, "aac.mp4"), Format: "h264", Audio: &AudioConfig{Codec: "none"}}, false},
		{"copy, opus only", SourceConfig{Input: sampleFile(t, "aac.mp4"), Format: "h264", Audio: &AudioConfig{Codec: "opus"}}, false},
		{"encoded", SourceConfig{Input: "demo:testsrc2", Size: "320x240", Fps: 30, Encoder: "libx264"}, false},
		{"second stage", SourceConfig{Input: "demo:testsrc2", Size: "320x240", Fps: 30, Encoder: "libx264"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.src.Alias = "door"
			const n = 15
			alone, _, _ := record(t, c.src, c.remux, false, n)
			rec, live, _ := record(t, c.src, c.remux, true, n)

			require.Equal(t, alone.init.Bytes, rec.init.Bytes, "the init segment")
			for i := range n {
				require.True(t, bytes.Equal(alone.frags[i].Bytes, rec.frags[i].Bytes), "fragment %d is not the one recorded without a live output", i)
			}

			require.Equal(t, rec.init.Bytes, live.init.Bytes, "one init segment for both")
			for _, tr := range rec.init.Tracks {
				want, at := rec.samples(tr.ID)
				got, gotAt := live.samples(tr.ID)
				require.NotEmpty(t, want)
				k := min(len(want), len(got))
				require.GreaterOrEqual(t, k, len(want)*3/4, "live has what is recorded")
				require.Equal(t, at[:k], gotAt[:k], "track %d: the same times", tr.ID)
				for i := range k {
					require.True(t, bytes.Equal(want[i], got[i]), "track %d: sample %d", tr.ID, i)
				}
			}
			for i, f := range live.frags {
				v := f.Video(live.init)
				if v == nil {
					continue
				}
				require.LessOrEqual(t, len(v.Samples), 2, "live fragment %d", i)
				for k, sm := range v.Samples {
					if live.init.Video().SampleKey(f.Bytes[sm.Off:sm.Off+sm.Size], sm) {
						require.Zero(t, k, "a keyframe begins its fragment")
					}
				}
			}
		})
	}
}

// Live does not wait for the recording's fragments: with fragments of a
// second, a frame is out for live that much before it is recorded.
func TestSplitLiveIsAheadOfTheRecording(t *testing.T) {
	needFfmpeg(t)
	src := SourceConfig{Alias: "door", Input: "demo:testsrc2", Size: "320x240", Fps: 30, Encoder: "libx264", Fragment: time.Second, Audio: &AudioConfig{Codec: "none"}}
	rec, live, _ := record(t, src, false, true, 3)
	id := rec.init.Video().ID
	whole := map[int64]time.Time{}
	for i, f := range live.frags {
		whole[f.Traf(id).Time] = live.at[i]
	}
	for i, f := range rec.frags {
		at, ok := whole[f.Traf(id).Time]
		require.True(t, ok, "a recorded fragment's first frame begins a live one")
		require.Greater(t, rec.at[i].Sub(at), 600*time.Millisecond, "fragment %d", i)
	}
}

// A relay that takes nothing costs the recording nothing: the tee drops what
// waits too long, the live output stays read, and the capture keeps its pace
// and its bytes.
func TestBlockedRelayDoesNotReachTheRecording(t *testing.T) {
	needFfmpeg(t)
	src := SourceConfig{Alias: "door", Input: "demo:testsrc2", Size: "640x480", Fps: 30, Encoder: "libx264", Audio: &AudioConfig{Codec: "none"}}
	const n = 40 // about eight seconds
	alone, _, _ := record(t, src, false, false, n)

	p := &Producer{log: slog.New(slog.DiscardHandler)}
	p.relay = newRelayLink(p)
	id := pdid.New(8)
	s := &source{cfg: src, row: api.Source_builder{Id: id.Bytes()}.Build()}
	p.relay.start(id)
	rec := &stream{}
	c := &Capture{
		Ffmpeg: "ffmpeg", Source: src, Log: p.log,
		Profile: func() (int64, time.Duration) { return 2_000_000, time.Second },
		Live:    func(r io.Reader) { p.readLive(s, r) },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.Run(ctx, func(r io.Reader) {
		rec.read(r, func(k int) {
			if k == n {
				cancel()
			}
		})
	})
	require.GreaterOrEqual(t, len(rec.frags), n)
	for i := range n {
		require.True(t, bytes.Equal(alone.frags[i].Bytes, rec.frags[i].Bytes), "fragment %d", i)
	}
	took, usual := rec.at[n-1].Sub(rec.at[0]), alone.at[n-1].Sub(alone.at[0])
	require.InDelta(t, usual.Seconds(), took.Seconds(), 1, "at the pace it has alone")
	require.Greater(t, p.relay.dropped, int64(0), "the tee was full")
	require.LessOrEqual(t, p.relay.backlogs[id].n, sendQueue+1)
}

// An input the tee cannot take, MPEG-TS, whose packets carry that
// container's codec tags, is recorded all the same: the capture starts again
// at once without a live output, and Split says so.
func TestSplitRefusedFallsBack(t *testing.T) {
	needFfmpeg(t)
	ts := filepath.Join(t.TempDir(), "in.ts")
	out, err := exec.Command("ffmpeg", "-v", "error", "-i", strings.TrimPrefix(sampleFile(t, "aac.mp4"), "file:"), "-map", "0", "-c", "copy", "-f", "mpegts", ts).CombinedOutput()
	require.NoError(t, err, string(out))
	src := SourceConfig{Alias: "door", Input: "file:" + ts, Format: "h264", Audio: &AudioConfig{Codec: "opus"}}
	began := time.Now()
	_, live, c := record(t, src, false, true, 5)
	require.Less(t, time.Since(began), 10*time.Second)
	require.Empty(t, live.frags)
	require.True(t, c.unsplit)
	require.False(t, c.Split())
	require.Zero(t, c.Restarts(), "not a failure")
}

// Audio the MP4 muxer refuses is still told from a tee it refuses: the
// capture encodes it as AAC, live output and all (§38.3).
func TestSplitKeepsTheAudioFallback(t *testing.T) {
	needFfmpeg(t)
	src := SourceConfig{Alias: "door", Input: sampleFile(t, "ulaw.mkv"), Format: "h264"}
	rec, live, c := record(t, src, false, true, 5)
	require.Equal(t, "aac", c.AudioFallback())
	require.False(t, c.unsplit)
	require.NotNil(t, rec.init.Opus())
	require.NotEmpty(t, live.frags)
}

// A reader of live that gives up costs the recording nothing, and from then
// on what is recorded is what live gets.
func TestSplitLiveReaderEnds(t *testing.T) {
	needFfmpeg(t)
	rec := &stream{}
	c := &Capture{
		Ffmpeg: "ffmpeg", Source: SourceConfig{Alias: "door", Input: "demo:testsrc2", Size: "320x240", Fps: 30, Encoder: "libx264"}, Log: slog.New(slog.DiscardHandler),
		Profile: func() (int64, time.Duration) { return 2_000_000, time.Second },
		Live:    func(r io.Reader) { io.CopyN(io.Discard, r, 20_000) },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	split := true
	c.Run(ctx, func(r io.Reader) {
		rec.read(r, func(k int) {
			if k == 20 {
				split = c.Split()
				cancel()
			}
		})
	})
	require.GreaterOrEqual(t, len(rec.frags), 20)
	require.False(t, split)
}

// Which captures are asked for a live output: one whose muxer Shale runs,
// and whose recording it would not change.
func TestSplits(t *testing.T) {
	base := SourceConfig{Input: "rtsp://camera/1", Format: "h264"}
	for _, c := range []struct {
		name  string
		edit  func(*SourceConfig)
		remux bool
		want  bool
	}{
		{"rtsp", func(*SourceConfig) {}, false, true},
		{"encoder options", func(s *SourceConfig) { s.EncoderOptions = map[string]string{"preset": "veryfast"} }, false, true},
		{"flags of its own", func(s *SourceConfig) { s.EncoderOptions = map[string]string{"flags:v": "+low_delay"} }, false, false},
		{"muxer options", func(s *SourceConfig) { s.EncoderOptions = map[string]string{"video_track_timescale": "90000"} }, false, false},
		{"extra output args", func(s *SourceConfig) { s.ExtraOutputArgs = []string{"-shortest"} }, false, false},
		{"extra output args, second stage", func(s *SourceConfig) { s.ExtraOutputArgs = []string{"-shortest"} }, true, true},
		{"fragments as short already", func(s *SourceConfig) { s.Fragment = MinFragDuration }, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := base
			c.edit(&src)
			require.Equal(t, c.want, (&Capture{Live: func(io.Reader) {}}).splits(src, c.remux))
			require.False(t, (&Capture{}).splits(src, c.remux), "nobody reads it")
			require.False(t, (&Capture{Live: func(io.Reader) {}, unsplit: true}).splits(src, c.remux))
		})
	}
}

// What waits for the relay (§39.3): bounded for each source by itself, and
// after a drop nothing until the source's next key fragment.
func TestBacklogDropsUpToAKeyFragment(t *testing.T) {
	l := newRelayLink(&Producer{log: slog.New(slog.DiscardHandler)})
	busy, quiet := pdid.New(8), pdid.New(8)
	send := func(id pdid.Id, u unit, n int) { l.sendDataEpoch(id, "", u, make([]byte, n)) }
	take := func(now time.Time) (out []unit) {
		for len(l.send) > 0 {
			if q := <-l.send; l.takeData(q, now) {
				out = append(out, q.unit)
			}
		}
		return out
	}

	send(busy, unitInit, 10)
	send(busy, unitKey, 10)
	for range sendQueue + 10 {
		send(busy, unitDelta, 10)
	}
	require.Equal(t, sendQueue, len(l.send))
	send(quiet, unitInit, 10)
	send(quiet, unitKey, 10)
	send(quiet, unitDelta, 10)
	got := take(time.Now())
	require.Len(t, got, sendQueue+3, "one source's burst costs the other nothing")

	send(busy, unitDelta, 10)
	require.Empty(t, l.send, "there is a hole before it")
	send(busy, unitKey, 10)
	send(busy, unitDelta, 10)
	require.Equal(t, []unit{unitKey, unitDelta}, take(time.Now()))

	// By bytes, but one fragment always goes.
	send(busy, unitKey, sendBytes+1)
	send(busy, unitDelta, 10)
	require.Equal(t, []unit{unitKey}, take(time.Now()))

	// Too old is not live: dropped, the init segment aside, and what follows
	// until a key fragment too.
	send(quiet, unitInit, 10)
	send(quiet, unitKey, 10)
	require.Equal(t, []unit{unitInit}, take(time.Now().Add(liveBehind+time.Second)))
	send(quiet, unitDelta, 10)
	require.Empty(t, take(time.Now()))
	send(quiet, unitKey, 10)
	require.Equal(t, []unit{unitKey}, take(time.Now()))
	for _, b := range l.backlogs {
		require.Zero(t, b.n)
		require.Zero(t, b.bytes)
	}
}

// When the live output ends before the recording does, the recording's
// fragments go on from the first key fragment live did not have.
func TestRejoinContinuesPastWhatLiveSent(t *testing.T) {
	b, err := os.ReadFile("testdata/av.mp4")
	require.NoError(t, err)
	l := newRelayLink(&Producer{log: slog.New(slog.DiscardHandler)})
	id := pdid.New(8)
	s := &source{cfg: SourceConfig{Alias: "door"}, row: api.Source_builder{Id: id.Bytes()}.Build()}
	l.start(id)

	var frames []Frame
	r := NewMP4Reader(bytes.NewReader(b))
	var f Frame
	keys := []int{}
	for r.Next(&f) == nil {
		if f.Key {
			keys = append(keys, len(frames))
		}
		frames = append(frames, f)
	}
	require.GreaterOrEqual(t, len(keys), 2)
	for i := range keys[1] {
		l.feed(s, &frames[i], r.Init())
	}
	for len(l.send) > 0 {
		<-l.send
	}
	l.rejoin(s)
	for i := 1; i < len(frames); i++ {
		l.feed(s, &frames[i], r.Init())
	}
	require.Equal(t, unitInit, (<-l.send).unit)
	first := <-l.send
	require.Equal(t, unitKey, first.unit)
	require.True(t, bytes.Equal(frames[keys[1]].Payload, first.msg.GetData().GetPayload()), "nothing live had is sent twice")
}

// executable writes a script to run. No process is started while the file is
// open for writing: a child of a test beside this one would have it open until
// its own exec, and the script would not start meanwhile ("text file busy").
func executable(t *testing.T, path, body string) {
	t.Helper()
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	require.NoError(t, os.WriteFile(path, []byte(body), 0o755))
}

// script writes an ffmpeg that does what body says; in it, "$real" is the
// one of this host, and $n how many starts came before.
func script(t *testing.T, body string) string {
	t.Helper()
	real, err := exec.LookPath("ffmpeg")
	require.NoError(t, err)
	dir := t.TempDir()
	p := filepath.Join(dir, "ffmpeg")
	executable(t, p, "#!/bin/sh\nreal='"+real+"'\nn=$(cat '"+dir+"/n' 2>/dev/null || echo 0)\necho $((n+1)) > '"+dir+"/n'\n"+body+"\n")

	return p
}

// recordWith is a capture by another ffmpeg, until its recording has n
// fragments in one run.
func recordWith(t *testing.T, c *Capture, n int) *stream {
	t.Helper()
	rec := &stream{}
	if c.Log == nil {
		c.Log = slog.New(slog.DiscardHandler)
	}
	c.Profile = func() (int64, time.Duration) { return 2_000_000, time.Second }
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.Run(ctx, func(r io.Reader) {
		rec.read(r, func(k int) {
			if k == n {
				cancel()
			}
		})
	})
	require.GreaterOrEqual(t, len(rec.frags), n, "the capture recorded: %s", c.LastError())

	return rec
}

// hangs is an ffmpeg 7.0 or later that lost the race in its scheduler as it
// stopped (#415): its threads run on, it writes nothing and takes no
// interrupt.
const hangs = `while :; do sleep 0.1; done`

// An ffmpeg that refuses the audio, or the tee, and then never ends is ended,
// and the start after it records.
func TestCaptureEndsAnFfmpegThatRefusedAndHangs(t *testing.T) {
	needFfmpeg(t)
	const (
		audio  = "[mp4 @ 0x1] Could not find tag for codec pcm_mulaw in stream #1, codec not currently supported in container"
		tee    = "[tee @ 0x1] Slave muxer #0 failed, aborting."
		thread = "[af#0:2 @ 0x1] Terminating thread with return code -22 (Invalid argument)"
	)
	for _, c := range []struct {
		name              string
		said              []string
		live              bool
		fallback          string
		unsplit, restarts bool
	}{
		{"audio, live output", []string{audio, tee, thread}, true, "aac", false, false},
		{"audio, no live output", []string{audio, thread}, false, "aac", false, false},
		{"tee", []string{tee, thread}, true, "", true, false},
		{"another failure", []string{thread}, true, "", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			body := "if [ $n = 0 ]; then\ntrap '' INT\n"
			for _, l := range c.said {
				body += "echo '" + l + "' >&2\n"
			}
			cp := &Capture{
				Ffmpeg: script(t, body+hangs+"\nfi\nexec \"$real\" \"$@\""),
				Source: SourceConfig{Alias: "door", Input: sampleFile(t, "aac.mp4"), Format: "h264"},
			}
			if c.live {
				cp.Live = func(r io.Reader) { io.Copy(io.Discard, r) }
			}
			began := time.Now()
			recordWith(t, cp, 5)
			require.Greater(t, time.Since(began), stopGrace, "it hung")
			require.Less(t, time.Since(began), stopGrace+15*time.Second)
			require.Equal(t, c.fallback, cp.AudioFallback())
			require.Equal(t, c.unsplit, cp.unsplit)
			require.Equal(t, c.restarts, cp.Restarts() > 0)
		})
	}
}

// A capture that does not work with a live output, for a reason nobody
// foresaw, records without one and says so: whether it dies at its start,
// with the audio encoded or not, or each time a while after.
func TestSplitThatDiesRecordsWithout(t *testing.T) {
	needFfmpeg(t)
	const withLive = `case "$*" in *pipe:3*) `
	for _, c := range []struct {
		name, input, body string
	}{
		{"at its start", "aac.mp4", withLive + `echo boom >&2; exit 1;; esac; exec "$real" "$@"`},
		{"at its start, killed", "aac.mp4", withLive + `kill -9 $$;; esac; exec "$real" "$@"`},
		{"after the audio fallback", "ulaw.mkv", withLive + `case "$*" in *"-c:a:0 aac"*) echo boom >&2; exit 1;; esac;; esac; exec "$real" "$@"`},
		{"after starting", "aac.mp4", withLive + `exec timeout -s KILL 1 "$real" "$@";; esac; exec "$real" "$@"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var logs syncBuffer
			cp := &Capture{
				Ffmpeg: script(t, c.body), Log: slog.New(slog.NewTextHandler(&logs, nil)),
				Source: SourceConfig{Alias: "door", Input: sampleFile(t, c.input), Format: "h264"},
				Live:   func(r io.Reader) { io.Copy(io.Discard, r) },
			}
			recordWith(t, cp, 20)
			require.False(t, cp.Split())
			require.NotZero(t, cp.Restarts())
			require.Contains(t, logs.String(), "starting it without one")
		})
	}
}

// What a start says about the live output: a camera that is away says
// nothing, one that ran says it works, and a start without gives it another
// chance.
func TestSplitDoubts(t *testing.T) {
	c := &Capture{Log: slog.New(slog.DiscardHandler), Live: func(io.Reader) {}, Source: SourceConfig{Input: "rtsp://camera/1", Format: "h264"}}
	splits := func() bool { return c.splits(c.Source, false) }
	c.stderrLine("[in#0 @ 0x1] Error opening input: Connection refused", credential.InputSanitizer(c.Source.Input))
	c.splitEnded(true, false, time.Second)
	require.True(t, splits(), "the camera is away")
	c.inputLost = false
	c.stderrLine("rtsp://camera/1: Connection refused", credential.InputSanitizer(c.Source.Input))
	c.splitEnded(true, false, time.Second)
	require.True(t, splits(), "in ffmpeg 5.1's words")
	c.inputLost = false

	c.splitEnded(true, false, time.Second)
	require.False(t, splits(), "it recorded nothing")
	c.splitEnded(false, true, time.Hour)
	require.True(t, splits(), "asked for again")

	c.splitEnded(true, true, time.Second)
	c.splitEnded(true, true, time.Second)
	require.True(t, splits())
	c.splitEnded(true, true, 2*healthyRun)
	c.splitEnded(true, true, time.Second)
	c.splitEnded(true, true, time.Second)
	require.True(t, splits(), "it lasted in between")
	c.splitEnded(true, true, time.Second)
	require.False(t, splits())
}

// A reader of live that takes nothing and never returns holds up neither the
// recording nor the start after it.
func TestSplitStuckLiveReader(t *testing.T) {
	needFfmpeg(t)
	stuck := make(chan struct{})
	defer close(stuck)
	c := &Capture{
		Ffmpeg: script(t, `[ $n = 0 ] && exec timeout -s KILL 4 "$real" "$@"; exec "$real" "$@"`),
		// Enough that the pipe alone would not hold it.
		Source: SourceConfig{Alias: "door", Input: "demo:testsrc2", Size: "640x480", Fps: 30, Encoder: "libx264", Audio: &AudioConfig{Codec: "none"}},
		Live:   func(io.Reader) { <-stuck },
	}
	rec := recordWith(t, c, 25)
	require.Equal(t, int64(1), c.Restarts(), "the first was killed")
	n := len(rec.at)
	require.Less(t, rec.at[n-1].Sub(rec.at[0]), 10*time.Second, "at its pace")
}

// The buffer in front of a live reader ends rather than grows, or waits.
func TestLiveBufferIsBounded(t *testing.T) {
	l := newLiveBuffer()
	b := make([]byte, 1<<20)
	for range liveBuffered >> 20 {
		require.True(t, l.put(b))
	}
	require.False(t, l.put(b), "full")
	require.True(t, l.put(b), "told once")
	_, err := l.Read(b)
	require.ErrorIs(t, err, io.EOF)
}

// A second stage that dies alone does not leave the first running with
// nobody to record it.
func TestCaptureSecondStageDies(t *testing.T) {
	needFfmpeg(t)
	c := &Capture{
		Ffmpeg: script(t, `case "$*" in *"-f mpegts -i pipe:0"*) mkdir "$0.died" 2>/dev/null && exec timeout -s KILL 2 "$real" "$@";; esac; exec "$real" "$@"`),
		Remux:  true,
		Source: SourceConfig{Alias: "door", Input: "demo:testsrc2", Size: "320x240", Fps: 30, Encoder: "libx264"},
		Live:   func(r io.Reader) { io.Copy(io.Discard, r) },
	}
	recordWith(t, c, 25)
	require.Equal(t, int64(1), c.Restarts())
}
