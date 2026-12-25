package producer

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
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
	unsplit := c.unsplit || c.doubts >= splitDoubts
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
	c.stopLocked()
	c.mu.Unlock()
	c.Log.Warn("ffmpeg does not take a live output beside this recording; live gets the recording's fragments, up to fragment_duration later", "source", c.Source.Alias, "said", line)

	return true
}

// splitDoubts is how much doubt makes the next start go without a live
// output: one process that recorded nothing, or this many in a row that
// recorded and did not last.
const splitDoubts = 3

// splitEnded weighs a process that ended by itself: split says it had a live
// output, recorded that a fragment came out of it. splitRefused knows what
// ffmpeg says of a tee it does not take; this is for what it does not say. A
// recording is worth more than a live a few frames ahead of it, so a capture
// that does not work with a live output is started once without. That one
// may be no better, or last for days: the next start after it asks for a
// live output again. A camera that is away says nothing about it.
func (c *Capture) splitEnded(split, recorded bool, ran time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case !split || recorded && ran > healthyRun:
		c.doubts = 0
		return
	case c.inputLost:
		return
	case !recorded:
		c.doubts = splitDoubts
	default:
		c.doubts++
	}
	if c.doubts >= splitDoubts {
		c.Log.Warn("the capture does not keep running with a live output beside the recording; starting it without one, and live gets the recording's fragments, up to fragment_duration later", "source", c.Source.Alias, "recorded", recorded, "said", c.lastErr)
	}
}

// fragmentSeen passes a stream on and notes whether a fragment, and not only
// an init segment, was in it.
type fragmentSeen struct {
	r    io.Reader
	any  bool
	tail []byte
}

func (s *fragmentSeen) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if !s.any && n > 0 {
		s.tail = append(s.tail, p[:n]...)
		s.any = bytes.Contains(s.tail, []byte("moof"))
		if s.any {
			s.tail = nil
		} else {
			s.tail = append(s.tail[:0], s.tail[max(0, len(s.tail)-3):]...)
		}
	}

	return n, err
}

// liveOutput is the pipe a capture's live output comes through. done is
// closed when the pipe ended, and left when c.Live returned.
type liveOutput struct {
	r, w       *os.File
	done, left chan struct{}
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

	return &liveOutput{r: r, w: w, done: make(chan struct{}), left: make(chan struct{})}, nil
}

// readLive hands the started process's live output to c.Live, through a
// buffer: the pipe is read whatever c.Live does, since one nobody reads
// fills, and would hold up the process and the recording with it.
func (c *Capture) readLive(o *liveOutput) {
	o.w.Close()
	buf := newLiveBuffer()
	go func() {
		defer close(o.done)
		defer buf.close()
		b := make([]byte, 32<<10)
		for {
			n, err := o.r.Read(b)
			if !buf.put(b[:n]) {
				c.Log.Warn("live is not taking the capture's live output; it is let go until the next start, and the recording goes on", "source", c.Source.Alias)
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer close(o.left)
		c.Live(buf)
		buf.discard()
		c.mu.Lock()
		// One that came back late has nothing to say of the process that
		// runs now.
		if c.live == o.r {
			c.split = false
		}
		c.mu.Unlock()
	}()
}

// join waits for the reader once the process has ended: it has what the
// process wrote, and no longer than liveDrain for an end that does not come,
// of the pipe or of c.Live.
func (o *liveOutput) join() {
	o.r.SetReadDeadline(time.Now().Add(liveDrain))
	<-o.done
	select {
	case <-o.left:
	case <-time.After(liveDrain):
	}
}

// liveBuffered is how much of a live output waits for its reader.
const liveBuffered = 8 << 20

// liveBuffer is a pipe whose writer never waits. More than liveBuffered
// unread ends it: a stream with a hole in it is of no use to its reader.
type liveBuffer struct {
	mu   sync.Mutex
	cond *sync.Cond
	buf  bytes.Buffer
	// closed says nothing more is taken.
	closed bool
}

func newLiveBuffer() *liveBuffer {
	l := &liveBuffer{}
	l.cond = sync.NewCond(&l.mu)

	return l
}

// put adds p. It answers false when that ended the stream, once.
func (l *liveBuffer) put(p []byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return true
	}
	defer l.cond.Signal()
	if l.buf.Len()+len(p) > liveBuffered {
		l.closed, l.buf = true, bytes.Buffer{}
		return false
	}
	l.buf.Write(p)

	return true
}

func (l *liveBuffer) Read(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.buf.Len() == 0 && !l.closed {
		l.cond.Wait()
	}

	return l.buf.Read(p)
}

// close ends the stream after what is in it; discard ends it here.
func (l *liveBuffer) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	l.cond.Signal()
}

func (l *liveBuffer) discard() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed, l.buf = true, bytes.Buffer{}
}

const liveDrain = time.Second

func (o *liveOutput) close() {
	o.w.Close()
	o.r.Close()
}
