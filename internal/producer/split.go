package producer

import (
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// The live output (§38.7). What is recorded is muxed in fragments of
// `fragment_duration`, and a frame at a fragment's start is not out of the
// muxer before the last one is in: live, when it was sent those fragments,
// was as far behind the camera as they are long. So the process that muxes
// writes the same encoded packets twice: the recording to its standard
// output, exactly as it does alone, and live to a pipe of its own, in
// fragments of a frame or so. Nothing is encoded twice, the camera is read
// once, and the recording's bytes are the ones they were.
//
// ffmpeg does it with its tee muxer where it encodes, and with a second
// output where it only copies (a second stage, §38.3). A source whose stream
// Shale does not mux, a `command:`, a push or a `raw:` input, has one stream,
// and live gets its fragments as they come.

// LiveFragDuration bounds a fragment of the live output: a frame at up to 33
// a second, and the sound beside it. Shorter would gain nothing for video,
// whose frame leaves the muxer when the next one comes, and make a fragment
// of every audio packet, whose boxes are larger than it is.
const LiveFragDuration = 30 * time.Millisecond

// livePipe is the live output as the muxing process names it: the first of
// its extra files.
const livePipe = "pipe:3"

// SplitMuxArgs are the arguments of a capture's output when live is beside
// the recording: MuxArgs' muxer twice, behind one tee. A live output that
// fails is let go, and the recording goes on. The encoders are asked for
// global headers, as they are when ffmpeg sees the MP4 muxer itself.
func SplitMuxArgs(frag time.Duration) []string {
	mux := func(frag time.Duration) string {
		return "f=mp4:movflags=frag_keyframe+empty_moov+default_base_moof:frag_duration=" + strconv.FormatInt(frag.Microseconds(), 10)
	}

	return []string{"-flags", "+global_header", "-f", "tee", "[" + mux(frag) + "]pipe:1|[" + mux(LiveFragDuration) + ":onfail=ignore]" + livePipe}
}

// muxOptions are the encoder_options (§38.3) that say something to the MP4
// muxer rather than to an encoder. The tee takes none, and the recording is
// not to change by it.
var muxOptions = map[string]bool{
	"flags": true, "fflags": true, "movflags": true, "video_track_timescale": true, "use_editlist": true, "brand": true,
	"min_frag_duration": true, "frag_size": true, "frag_interleave": true, "write_tmcd": true, "write_prft": true,
	"avoid_negative_ts": true, "max_interleave_delta": true, "flush_packets": true, "muxdelay": true, "muxpreload": true,
}

// splits says whether the process that muxes src is asked for a live output;
// remux that it is a second stage, which takes none of the source's options.
func (c *Capture) splits(src SourceConfig, remux bool) bool {
	c.mu.Lock()
	unsplit := c.unsplit
	c.mu.Unlock()
	if c.Live == nil || unsplit || !extraFiles || src.fragment() <= LiveFragDuration {
		return false
	}
	if remux {
		return true
	}
	if len(src.ExtraOutputArgs) > 0 {
		return false
	}
	for k := range src.EncoderOptions {
		if name, _, _ := strings.Cut(k, ":"); muxOptions[name] {
			return false
		}
	}

	return true
}

// Split says whether the running process has a live output that is being
// read. While it is not, what is recorded is what live gets.
func (c *Capture) Split() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.split
}

// splitRefused looks at what the capture says on stderr: a tee that cannot
// write the recording, for an ffmpeg without that muxer or an input whose
// packets carry another container's codec tags (MPEG-TS), ends the process,
// which is started again at once without a live output, and is from then on.
// A live output that failed alone is given up until the next start. It
// answers true for the first.
func (c *Capture) splitRefused(line string) bool {
	c.mu.Lock()
	if c.live == nil {
		c.mu.Unlock()
		return false
	}
	if strings.Contains(line, "Slave muxer #1 failed") {
		// The reader ends with its pipe, and the recording's fragments take
		// over (readLive).
		c.live.Close()
		c.mu.Unlock()
		return false
	}
	// A muxer that refused the camera's audio says so as well, after
	// audioRefused had it started again.
	if c.kicked || !strings.Contains(line, "Slave muxer #0 failed") && !strings.Contains(line, "output format 'tee'") {
		c.mu.Unlock()
		return false
	}
	c.unsplit, c.kicked = true, true
	c.mu.Unlock()
	c.Log.Warn("ffmpeg does not take a live output beside this recording; live gets the recording's fragments, up to fragment_duration later", "source", c.Source.Alias, "said", line)

	return true
}

// liveOutput is the pipe a capture's live output comes through.
type liveOutput struct {
	r, w *os.File
	done chan struct{}
}

// newLiveOutput gives a process about to start its live pipe.
func (c *Capture) newLiveOutput(cmd *exec.Cmd) (*liveOutput, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.ExtraFiles = []*os.File{w}
	// Before the start: the process may say at once that it takes none.
	c.mu.Lock()
	c.split, c.live = true, r
	c.mu.Unlock()

	return &liveOutput{r: r, w: w, done: make(chan struct{})}, nil
}

// readLive hands the started process's live output to c.Live. Whatever that
// leaves is read and discarded: a pipe nobody reads fills, and would hold up
// the process and the recording with it.
func (c *Capture) readLive(o *liveOutput) {
	o.w.Close()
	go func() {
		defer close(o.done)
		c.Live(o.r)
		c.mu.Lock()
		c.split = false
		c.mu.Unlock()
		io.Copy(io.Discard, o.r)
	}()
}

// join waits for the reader once the process has ended: it has what the
// process wrote, and no longer than liveDrain for an end that does not come.
func (o *liveOutput) join() {
	o.r.SetReadDeadline(time.Now().Add(liveDrain))
	<-o.done
}

const liveDrain = time.Second

func (o *liveOutput) close() {
	o.w.Close()
	o.r.Close()
}
