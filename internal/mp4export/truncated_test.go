package mp4export

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/lesomnus/shale/internal/fmp4"
)

// cut is a recording whose producer died n bytes in: no index, and an end
// the control plane guessed.
func cut(b []byte, n int, at time.Time, guess time.Duration) Source {
	s := source(b[:n], at)
	s.End, s.Truncated = at.Add(guess), true
	return s
}

// ends is where each fragment of a recording ends in it.
func ends(t *testing.T, b []byte) []int {
	t.Helper()
	init, frags := parts(t, b)
	at := len(init)
	var out []int
	for _, f := range frags {
		at += len(f)
		out = append(out, at)
	}
	return out
}

// Wherever a recording was cut, what is exported of it is its whole fragments
// as they were, and never a byte of the torn one.
func TestTruncatedEndsWithItsLastWholeFragment(t *testing.T) {
	for _, name := range []string{"sample", "aac", "av"} {
		b := indexed(t, fixture(t, name))
		init, frags := parts(t, b)
		at := ends(t, b)
		for i := range frags {
			whole := at[i]
			moof := whole - len(frags[i]) + boxes(t, frags[i])[0].End
			for _, n := range []int{whole - len(frags[i]) + 5, moof - 1, moof, moof + 4, moof + 8, whole - 1, whole} {
				want := i
				if n == whole {
					want++
				}
				for _, guess := range []time.Duration{time.Second, time.Hour} {
					p, err := Prepare(context.Background(), []Source{cut(b, n, testStart, guess)}, testStart, testStart.Add(2*time.Hour))
					if want == 0 {
						if !errors.Is(err, ErrEmpty) {
							t.Fatalf("%s cut at %d has no whole fragment: %v", name, n, err)
						}
						continue
					}
					if err != nil {
						t.Fatalf("%s cut at %d: %v", name, n, err)
					}
					out := written(t, p)
					if !bytes.Equal(out[boxes(t, out)[1].End:], bytes.Join(frags[:want], nil)) {
						t.Fatalf("%s cut at %d is not its first %d fragments", name, n, want)
					}
					// The same bytes ending cleanly say how long it is.
					clean := append(append([]byte(nil), init...), bytes.Join(frags[:want], nil)...)
					if got, want := mehd(t, out), length(t, clean).Seconds()-p.Start().Sub(testStart).Seconds(); math.Abs(got-want) > 0.002 {
						t.Fatalf("%s cut at %d says it is %.3f s long, not %.3f", name, n, got, want)
					}
				}
			}
		}
	}
}

// indexed is a fixture with the index a producer ends a lamina with, its
// keyframes', in place of FFmpeg's, which has every fragment.
func indexed(t *testing.T, b []byte) []byte {
	t.Helper()
	init, frags := parts(t, b)
	parsed, err := fmp4.ParseInit(init)
	if err != nil {
		t.Fatal(err)
	}
	out := append([]byte(nil), init...)
	var keys []fmp4.KeyAt
	for _, x := range frags {
		f, err := fmp4.ParseFragment(x, parsed)
		if err != nil {
			t.Fatal(err)
		}
		if f.Key(parsed) {
			keys = append(keys, fmp4.KeyAt{Time: f.Video(parsed).Time, Offset: int64(len(out))})
		}
		out = append(out, x...)
	}
	return append(out, fmp4.Mfra(parsed.Video().ID, keys)...)
}

// mehd is how long a file says it is, in seconds.
func mehd(t *testing.T, b []byte) float64 {
	t.Helper()
	moov, _ := find(b, box{End: len(b)}, "moov")
	mvhd, _ := find(b, moov, "mvhd")
	mvex, _ := find(b, moov, "mvex")
	x, ok := find(b, mvex, "mehd")
	if !ok {
		t.Fatal("no mehd")
	}
	return float64(be32(b, x.Off+16)) / float64(be32(b, field(b, mvhd, 12, 20)))
}

// A producer that restarts leaves a complete recording, a truncated one and a
// complete one. They are one file, each where it was recorded.
func TestTruncatedBetweenWholeRecordings(t *testing.T) {
	b := indexed(t, fixture(t, "av"))
	_, frags := parts(t, b)
	at := ends(t, b)
	n := len(frags) - 2
	torn := at[n] - 100 // inside fragment n
	first, last := source(b, testStart), source(b, testStart.Add(20*time.Second))
	first.End, last.End = ended(t, b), ended(t, b).Add(20*time.Second)
	// The guess runs over the next recording: it is not believed.
	ss := []Source{first, cut(b, torn, testStart.Add(10*time.Second), 15*time.Second), last}
	p := prepare(t, ss, testStart, testStart.Add(time.Minute))
	out := written(t, p)
	want := bytes.Join([][]byte{media(t, b), media(t, b[:at[n-1]]), media(t, b)}, nil)
	if !bytes.Equal(media(t, out), want) {
		t.Fatal("not the three recordings' media")
	}
	got, own := times(t, out), times(t, b)
	for i, offset := range map[int]int64{0: 0, len(own): 10, len(own) + n: 20} {
		if d := got[i][1] - got[0][1]; d != offset*15360 {
			t.Fatalf("fragment %d is %d ticks in, not %d s", i, d, offset)
		}
	}
	ffprobe, ffmpeg := demuxTools(t)
	file := writeMedia(t, t.TempDir(), "restart.mp4", out)
	mediaCommand(t, ffmpeg, "-nostdin", "-v", "error", "-xerror", "-i", file, "-map", "0", "-f", "null", "-")
	packets := streamPackets(demux(t, ffprobe, file))
	alone := streamPackets(demux(t, ffprobe, writeMedia(t, t.TempDir(), "alone.mp4", b)))
	short := streamPackets(demux(t, ffprobe, writeMedia(t, t.TempDir(), "short.mp4", b[:at[n-1]])))
	for track := range alone {
		if len(packets[track]) != 2*len(alone[track])+len(short[track]) {
			t.Fatalf("track %d has %d packets", track, len(packets[track]))
		}
	}
}

// A range is cut at a truncated recording's keyframes as at another's, and
// its own end decides whether it is in the range, whatever was guessed.
func TestTruncatedIsCutAtKeyframes(t *testing.T) {
	b := indexed(t, fixture(t, "sample"))
	whole := source(b, testStart)
	whole.End = ended(t, b)
	m, err := read(context.Background(), whole)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.keys) < 3 {
		t.Fatalf("%d keyframes", len(m.keys))
	}
	key := func(i int) time.Time {
		return testStart.Add(time.Duration(float64(m.keys[i].Time-m.keys[0].Time) / float64(m.timescale) * float64(time.Second)))
	}
	from, to := key(1).Add(50*time.Millisecond), key(1).Add(100*time.Millisecond)
	for _, guess := range []time.Duration{time.Millisecond, time.Hour} {
		s := cut(b, int(m.dataEnd), testStart, guess)
		if !bytes.Equal(written(t, prepare(t, []Source{s}, from, to)), written(t, prepare(t, []Source{whole}, from, to))) {
			t.Fatal("not cut as the whole recording")
		}
		if _, err := Prepare(context.Background(), []Source{s}, whole.End.Add(time.Second), testStart.Add(time.Minute)); !errors.Is(err, ErrEmpty) {
			t.Fatalf("a range after its end: %v", err)
		}
	}
}

// One with nothing to play takes no other recording's export with it; one
// that cannot be read does, since footage would be missing unsaid.
func TestTruncatedThatDoesNotPlay(t *testing.T) {
	b := indexed(t, fixture(t, "av"))
	init, _ := parts(t, b)
	whole := source(b, testStart)
	want := written(t, prepare(t, []Source{whole}, testStart, testStart.Add(time.Hour)))
	late := testStart.Add(10 * time.Second)
	for name, x := range map[string][]byte{"no fragment": init, "no container": bytes.Repeat([]byte("noise"), 100), "zeros": make([]byte, 1000), "a few bytes": init[:5], "a fragment first": b[len(init):]} {
		s := cut(x, len(x), late, time.Minute)
		if got := written(t, prepare(t, []Source{whole, s}, testStart, testStart.Add(time.Hour))); !bytes.Equal(got, want) {
			t.Fatalf("%s: not the whole recording alone", name)
		}
	}
	ss, rs := counted(b, 2)
	ss[1].Truncated = true
	rs[1].fail = errors.New("disk")
	if _, err := Prepare(context.Background(), ss, testStart, testStart.Add(time.Hour)); err == nil || errors.Is(err, ErrEmpty) {
		t.Fatalf("a failed read: %v", err)
	}
}

// Where the encoder changed after a truncated recording, the parts are by
// when it did end, and each exports.
func TestChangeAfterTruncated(t *testing.T) {
	b := indexed(t, fixture(t, "av"))
	y := repacked(t, b)
	at := testStart.Add(10 * time.Second)
	_, err := Prepare(context.Background(), []Source{cut(b, len(b)/2, testStart, time.Hour), source(y, at)}, testStart, testStart.Add(time.Minute))
	var c *ChangedError
	if !errors.As(err, &c) || len(c.Parts) != 2 || !c.Parts[0].To.Equal(at) || !c.Parts[1].From.Equal(at) {
		t.Fatalf("err=%v parts=%+v", err, c)
	}
}
