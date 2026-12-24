package mp4export

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Two SPSs of one camera, set from 25 to 30 fps: they differ in the VUI's
// num_units_in_tick and time_scale alone (1/50, then 1001/60060), and in how
// long they are for it. ts/test/export.mjs compares the same two.
const (
	sps25 = "67640028acd381e0089f96100000030010000003032840"
	sps30 = "67640028acd381e0089f961000003e90000ea9c840"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// stsdOf is a video `stsd` of one avc1 entry, with these boxes after its avcC.
func stsdOf(sps, pps []byte, more ...[]byte) []byte {
	avcC := bx("avcC", []byte{1, sps[1], sps[2], sps[3], 0xff, 0xe1}, u16(len(sps)), sps, []byte{1}, u16(len(pps)), pps)
	entry := bx("avc1", append([][]byte{make([]byte, 78), avcC}, more...)...)
	return fullBx("stsd", 0, u32s(1), entry)
}

func u16(n int) []byte { return []byte{byte(n >> 8), byte(n)} }

func TestSampleEntriesCompareDecoding(t *testing.T) {
	pps := unhex(t, "68ee3cb0")
	want := sampleEntries(stsdOf(unhex(t, sps25), pps))
	btrt := bx("btrt", u32s(0, 4_000_000, 2_000_000))
	for name, stsd := range map[string][]byte{
		"frame rate": stsdOf(unhex(t, sps30), pps),
		"bitrate":    stsdOf(unhex(t, sps25), pps, btrt),
		"both":       stsdOf(unhex(t, sps30), pps, btrt),
	} {
		if !bytes.Equal(sampleEntries(stsd), want) {
			t.Errorf("%s: compares as another encoding", name)
		}
	}
	// Any other bit of the SPS or PPS says how samples are decoded.
	other := func(name string, sps, pps []byte) {
		if bytes.Equal(sampleEntries(stsdOf(sps, pps)), want) {
			t.Errorf("%s: compares as the same encoding", name)
		}
	}
	other("pps", unhex(t, sps25), unhex(t, "68ee3c80"))
	same := 0
	for bit := range 8 * len(sps25) / 2 {
		sps := unhex(t, sps25)
		sps[bit/8] ^= 0x80 >> (bit % 8)
		if bytes.Equal(sampleEntries(stsdOf(sps, pps)), want) {
			same++
			// The timing fields begin 91 bits in, before emulation prevention.
			if bit < 91 {
				t.Errorf("SPS bit %d: compares as the same encoding", bit)
			}
		}
	}
	if same < 32 {
		t.Errorf("only %d bits of the timing are free", same)
	}
	// Whatever does not read is compared as it is, and nothing panics.
	for n := range len(sps25) / 2 {
		sps := append(unhex(t, sps25)[:n], make([]byte, 4)...)
		other("a cut SPS", sps, pps)
	}
	whole := stsdOf(unhex(t, sps25), pps)
	for n := range whole {
		sampleEntries(whole[:n])
	}
}

// repacked is a recording with another PPS, which its samples are not
// decoded by: enough for it to need an init segment of its own.
func repacked(t *testing.T, b []byte) []byte {
	t.Helper()
	b = bytes.Clone(b)
	at := bytes.Index(b, []byte("avcC"))
	if at < 0 {
		t.Fatal("no avcC")
	}
	n := int(b[at+10])<<8 | int(b[at+11]) // the one SPS
	b[at+12+n+3+1] ^= 0x10                // in the one PPS
	return b
}

// A range across changes of the encoder is refused with where they are and
// the parts that export, and each part does, as the recordings it is of.
func TestChangeSaysThePartsThatExport(t *testing.T) {
	x := fixture(t, "av")
	y := repacked(t, x)
	at := func(b []byte, off time.Duration) Source {
		s := source(b, testStart.Add(off))
		s.End = ended(t, b).Add(off)
		return s
	}
	start, end := testStart.Add(-time.Minute), testStart.Add(time.Hour)
	for _, tc := range []struct {
		name  string
		ss    []Source
		parts [][]int // the sources of each
	}{
		{"one change", []Source{at(x, 0), at(x, 10*time.Second), at(y, 20*time.Second), at(y, 30*time.Second)}, [][]int{{0, 1}, {2, 3}}},
		{"and back", []Source{at(x, 0), at(y, 10*time.Second), at(x, 20*time.Second)}, [][]int{{0}, {1}, {2}}},
		// The encoder that begins is dated before the one that ended is over.
		{"overlapping", []Source{at(x, 0), at(y, ended(t, x).Sub(testStart)-300*time.Millisecond)}, [][]int{{0}, {1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies := map[time.Time][]byte{}
			for _, s := range tc.ss {
				b := make([]byte, s.Size)
				if _, err := s.Reader.ReadAt(b, 0); err != nil {
					t.Fatal(err)
				}
				bodies[s.Start] = b
			}
			_, err := Prepare(context.Background(), tc.ss, start, end)
			var c *ChangedError
			if !errors.Is(err, ErrChanged) || !errors.As(err, &c) {
				t.Fatalf("err=%v", err)
			}
			if len(c.Changes) != len(tc.parts)-1 || len(c.Parts) != len(tc.parts) {
				t.Fatalf("%d changes, parts %v", len(c.Changes), c.Parts)
			}
			for i, at := range c.Changes {
				if want := tc.ss[tc.parts[i+1][0]].Start; !at.Equal(want) {
					t.Fatalf("change %d at %s, want %s", i, at, want)
				}
			}
			if !c.Parts[0].From.Equal(start) || !c.Parts[len(c.Parts)-1].To.Equal(end) {
				t.Fatalf("the parts are not of the range: %v", c.Parts)
			}
			for i, part := range c.Parts {
				p := prepare(t, tc.ss, part.From, part.To)
				var want []byte
				for _, k := range tc.parts[i] {
					want = append(want, media(t, bodies[tc.ss[k].Start])...)
				}
				out := written(t, p)
				if got := media(t, out); !bytes.Equal(got, want) {
					t.Fatalf("part %d holds %d bytes of media, want %d", i, len(got), len(want))
				}
				avcC := func(b []byte) []byte { return b[bytes.Index(b, []byte("avcC")):][:40] }
				if !bytes.Equal(avcC(out), avcC(bodies[tc.ss[tc.parts[i][0]].Start])) {
					t.Fatalf("part %d has another recording's parameter sets", i)
				}
			}
		})
	}
}

// A range that ends where a recording begins holds none of it.
func TestRangeEndsBeforeItsEnd(t *testing.T) {
	b := fixture(t, "av")
	second := testStart.Add(10 * time.Second)
	p := prepare(t, []Source{source(b, testStart), source(b, second)}, testStart, second)
	if !bytes.Equal(media(t, written(t, p)), media(t, b)) {
		t.Fatal("not the first recording alone")
	}
}

// A camera set from 25 to 30 fps exports as one file, whose every picture
// after the change decodes as it does from its own recording, though the
// file has the first recording's parameter sets alone and its samples none.
// Other parameter sets do not: that is refused.
func TestFFmpegFrameRateChange(t *testing.T) {
	ffprobe, ffmpeg := demuxTools(t)
	if !strings.Contains(string(mediaCommand(t, ffmpeg, "-hide_banner", "-encoders")), "libx264") {
		t.Skip("ffmpeg has no libx264 encoder for the generated fixtures")
	}
	dir := t.TempDir()
	encode := func(name, rate string, args ...string) ([]byte, string) {
		file := filepath.Join(dir, name+".mp4")
		all := append([]string{"-nostdin", "-v", "error", "-y",
			"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=" + rate,
			"-t", "4", "-c:v", "libx264", "-threads", "1", "-profile:v", "high", "-level", "4.0", "-pix_fmt", "yuv420p", "-g", rate, "-bf", "2"}, args...)
		mediaCommand(t, ffmpeg, append(all, "-video_track_timescale", "90000",
			"-movflags", "+frag_keyframe+empty_moov+default_base_moof", file)...)
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		return b, file
	}
	a, _ := encode("a", "25")
	z, zFile := encode("z", "30", "-maxrate", "3M", "-bufsize", "6M") // and a btrt
	entries := func(b []byte) []byte {
		init, _ := parts(t, b)
		at := bytes.Index(init, []byte("stsd"))
		return init[at-4:]
	}
	if bytes.Equal(entries(a), entries(z)) {
		t.Fatal("the fixtures must state their frame rates")
	}
	first, second := source(a, testStart), source(z, testStart.Add(4*time.Second))
	first.End, second.End = testStart.Add(4*time.Second), testStart.Add(8*time.Second)
	p := prepare(t, []Source{first, second}, testStart, testStart.Add(time.Hour))
	file := writeMedia(t, dir, "export", written(t, p))
	out := demux(t, ffprobe, file)
	checkPlays(t, ffmpeg, out, file, p, 8)
	video := streamPackets(out)[0]
	if len(video) != 4*25+4*30 {
		t.Fatalf("%d packets", len(video))
	}
	nearTime(t, "a frame at 25 fps", packetTime(t, video[50].DTS)-packetTime(t, video[49].DTS), 1./25, 0.0001)
	nearTime(t, "a frame at 30 fps", packetTime(t, video[160].DTS)-packetTime(t, video[159].DTS), 1./30, 0.0001)
	pictures := func(file string, args ...string) []string {
		all := append([]string{"-nostdin", "-v", "error", "-i", file}, args...)
		lines := strings.Split(strings.TrimSpace(string(mediaCommand(t, ffmpeg, append(all, "-fps_mode", "passthrough", "-f", "framemd5", "-")...))), "\n")
		var out []string
		for _, l := range lines {
			if !strings.HasPrefix(l, "#") {
				f := strings.Split(l, ",")
				out = append(out, strings.TrimSpace(f[len(f)-1]))
			}
		}
		return out
	}
	got, want := pictures(file), pictures(zFile)
	if len(got) != 220 || len(want) != 120 || strings.Join(got[100:], " ") != strings.Join(want, " ") {
		t.Fatalf("the pictures after the change differ: %d and %d", len(got), len(want))
	}

	other, _ := encode("other", "25", "-coder", "0")
	_, err := Prepare(context.Background(), []Source{first, source(other, testStart.Add(4*time.Second))}, testStart, testStart.Add(time.Hour))
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("another PPS: %v", err)
	}
}
