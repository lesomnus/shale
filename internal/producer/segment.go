package producer

import (
	"errors"
	"io"
	"sync"
	"time"

	"github.com/lesomnus/shale/internal/fmp4"
	"github.com/lesomnus/shale/internal/upload"
)

// Segment is one lamina in the making: bytes that grow while the capture
// runs and an uploader reads them, closed when the segment is cut (§38.2).
// It is the RAM the producer holds under its `retain` policy (§16).
type Segment struct {
	// CaptureEpoch is fixed by the read loop at segment creation. Old queued
	// bytes retain their original incarnation through delayed allocation/commit.
	CaptureEpoch string
	// Started is the arrival time of the first keyframe; Ended the arrival
	// time of the next segment's first keyframe, or the last packet when
	// the source stopped (§38.2).
	Started time.Time
	Ended   time.Time
	// Slot is the schedule slot the segment belongs to.
	Slot time.Time
	// Early says the segment was cut early for running over its ceiling.
	Early bool
	// Stopped says the camera stopped rather than the schedule cutting it.
	Stopped bool
	// Live says its live may be handed to the satellite its uploads go
	// through, which feeds the relay from them (§41.8): `live_feed: auto`,
	// and a stream that needs no live helper.
	Live bool

	mu   sync.Mutex
	cond *sync.Cond
	// marks are where each write began and when, for how old the bytes at
	// an offset are (LiveFrom).
	marks []segMark
	// dark says the segment opened while the scene was dark past the
	// source's threshold, and is skipped unless the scene is lit before
	// it closes (§38.10).
	dark bool
	// chunks hold the bytes from base on, segChunk at a time: under
	// `retain: written` the bytes a node reported durable are released and
	// base moves up (§12.2). held is how many there are.
	//
	// Not one slice grown by append: a lamina is tens of megabytes, and
	// growing one slice to that copies it over and over, allocates twice
	// what it holds, and makes the capture's reader, which does the
	// writing, pay for the collector's work (GC assist) for seconds while
	// the camera's frames are dropped. A chunk is allocated once and filled.
	chunks    [][]byte
	held      int64
	base      int64
	closed    bool
	discarded bool
	// gaveUp says the RAM budget gave the segment up (§16), and gaveUpAt how
	// much of it had been let go by then because a node or a satellite had
	// it.
	gaveUp   bool
	gaveUpAt int64
	// passed says a satellite passed the segment through rather than took
	// it under `retain: accepted` (§41.9): it goes on as under `committed`.
	passed bool
	// sent is how far requests of the segment went at each key they were
	// sent to; its uploader's alone (§12.5).
	sent upload.Sent
	// back is the lamina the segment was offered to a satellite under and
	// that is the producer's to upload after all, nil when there is none; its
	// uploader's alone (§41.9).
	back *takenBack
}

// Span is when the segment's data starts and, once closed, ends.
func (s *Segment) Span() (time.Time, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.Started, s.Ended
}

// Epoch is the capture incarnation the segment belongs to.
func (s *Segment) Epoch() string { return s.CaptureEpoch }

// pass marks the segment passed through by a satellite (§41.9).
func (s *Segment) pass() {
	s.mu.Lock()
	s.passed = true
	s.mu.Unlock()
}

// wasPassed says a satellite passed the segment through.
func (s *Segment) wasPassed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.passed
}

// NewSegment makes a segment for a test or a synthetic producer.
func NewSegment(started time.Time, tables []byte) *Segment {
	return newSegment(started, started, tables)
}

func newSegment(started, slot time.Time, tables []byte) *Segment {
	s := &Segment{Started: started, Slot: slot}
	s.cond = sync.NewCond(&s.mu)
	s.write(tables)

	return s
}

// segChunk is how much of a segment one allocation holds.
const segChunk = 1 << 20

// Write appends bytes. A discarded segment counts them and keeps none.
func (s *Segment) Write(b []byte) {
	s.mu.Lock()
	if s.discarded {
		s.base += int64(len(b))
	} else {
		s.write(b)
	}
	s.mu.Unlock()
	s.cond.Broadcast()
}

// segMark is where a write began, and when.
type segMark struct {
	off int64
	at  time.Time
}

// LiveFrom is where the live of a request that reads from `off` begins
// (§41.8): `off` when the bytes there were written within `behind` of now,
// else the first written since, else the end, where the next bytes will
// be. Bytes older than that are a backlog, sent to the node but not to
// anyone watching.
func (s *Segment) LiveFrom(off int64, now time.Time, behind time.Duration) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	end := s.base + s.held
	for i, m := range s.marks {
		next := end
		if i+1 < len(s.marks) {
			next = s.marks[i+1].off
		}
		if next <= off || now.Sub(m.at) > behind {
			continue
		}

		return max(off, m.off)
	}

	return max(off, end)
}

// write copies bytes into the last chunk and new ones as it fills.
func (s *Segment) write(b []byte) {
	if len(b) > 0 {
		s.marks = append(s.marks, segMark{off: s.base + s.held, at: time.Now()})
	}
	s.held += int64(len(b))
	for len(b) > 0 {
		n := len(s.chunks)
		if n == 0 || len(s.chunks[n-1]) == cap(s.chunks[n-1]) {
			s.chunks = append(s.chunks, make([]byte, 0, segChunk))
			n++
		}
		last := s.chunks[n-1]
		k := min(len(b), cap(last)-len(last))
		s.chunks[n-1] = append(last, b[:k]...)
		b = b[k:]
	}
}

// at is the held bytes from an offset at or above base to the end of the
// chunk it falls in; empty at the end.
func (s *Segment) at(off int64) []byte {
	rel := off - s.base
	for _, c := range s.chunks {
		if rel < int64(len(c)) {
			return c[rel:]
		}
		rel -= int64(len(c))
	}

	return nil
}

// Discard lets every byte go, now and as they keep arriving: the segment
// was given up (lost, or cut short at a node's offset) while the capture
// still writes into it, and what comes until its cut has nowhere to go.
// Len keeps counting so the schedule cuts it as it would any other.
func (s *Segment) Discard() {
	s.mu.Lock()
	s.discarded = true
	s.base += s.held
	s.chunks, s.held, s.marks = nil, 0, nil
	s.mu.Unlock()
	s.cond.Broadcast()
}

// GiveUp marks the segment given up for the RAM budget (§16): its source's
// uploader, which may be in the middle of sending it, takes it off the
// queue and accounts for it. Discard lets the bytes go.
func (s *Segment) GiveUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.gaveUp {
		s.gaveUp, s.gaveUpAt = true, s.base
	}
}

// GivenUp says whether GiveUp was called, and how much a node or a
// satellite had by then of what is not here any more.
func (s *Segment) GivenUp() (at int64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.gaveUpAt, s.gaveUp
}

// Dark says whether the segment is one to skip (§38.10).
func (s *Segment) Dark() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.dark
}

// SetDark marks the segment as one to skip, or not any more.
func (s *Segment) SetDark(v bool) {
	s.mu.Lock()
	s.dark = v
	s.mu.Unlock()
	s.cond.Broadcast()
}

// Close ends the segment.
func (s *Segment) Close(ended time.Time) {
	s.mu.Lock()
	s.closed = true
	s.Ended = ended
	s.mu.Unlock()
	s.cond.Broadcast()
}

// Len is the bytes so far, released ones included.
func (s *Segment) Len() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.base + s.held
}

// Held is the bytes still in RAM: what the budget counts (§16).
func (s *Segment) Held() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.held
}

// Released is the offset below which the bytes were let go (§12.2).
func (s *Segment) Released() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.base
}

// Release lets the bytes below `upTo` go: a node reported them durable and
// `retain: written` keeps only what is above (§12.2). The chunks wholly
// below go, so the memory really does; the one the offset falls in stays
// until the bytes after it go too. A reader below the offset then fails,
// so the segment can no longer be sent from its start to anyone else.
func (s *Segment) Release(upTo int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if upTo <= s.base {
		return
	}
	if end := s.base + s.held; upTo > end {
		upTo = end
	}
	drop := upTo - s.base
	for len(s.chunks) > 0 && drop > 0 {
		c := s.chunks[0]
		if drop < int64(len(c)) {
			// The rest of this chunk is still held; the last chunk, which
			// writes go on into, keeps its capacity.
			s.chunks[0] = c[drop:]
			break
		}
		drop -= int64(len(c))
		if len(s.chunks) == 1 && len(c) < cap(c) {
			s.chunks[0] = c[len(c):]
			break
		}
		s.chunks[0] = nil
		s.chunks = s.chunks[1:]
	}
	s.held -= upTo - s.base
	s.base = upTo
	n := 0
	for n+1 < len(s.marks) && s.marks[n+1].off <= upTo {
		n++
	}
	s.marks = s.marks[n:]
}

// Closed says whether the segment is complete.
func (s *Segment) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.closed
}

// Bytes is the segment, for a buffered upload after Close: what is held,
// which is the whole of it unless bytes were released, copied out of the
// chunks.
func (s *Segment) Bytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]byte, 0, s.held)
	for _, c := range s.chunks {
		out = append(out, c...)
	}

	return out
}

// ReaderFrom reads the segment from an offset, blocking for bytes that have
// not arrived yet and ending when the segment is closed, so a live upload
// streams what a capture produces (§12.2).
func (s *Segment) ReaderFrom(offset int64) io.Reader {
	return &segReader{s: s, off: offset}
}

type segReader struct {
	s   *Segment
	off int64
}

var (
	errPastEnd  = errors.New("segment: offset past the end")
	errReleased = errors.New("segment: the bytes at this offset were released")
)

func (r *segReader) Read(p []byte) (int, error) {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.off < s.base {
		return 0, errReleased
	}
	for s.base+s.held <= r.off {
		if s.closed {
			if s.base+s.held < r.off {
				return 0, errPastEnd
			}

			return 0, io.EOF
		}
		s.cond.Wait()
	}
	n := copy(p, s.at(r.off))
	r.off += int64(n)

	return n, nil
}

// Schedule is when a source's segments are due (§12.2, §38.2).
type Schedule struct {
	// Duration is the agreed segment duration; Phase the member's offset.
	Duration time.Duration
	Phase    time.Duration
	// Ceiling is max_bitrate × duration in bytes: a segment that reaches it
	// before its phase is cut early (§38.2).
	Ceiling int64
}

// SlotOf is the slot a time falls in.
func (s Schedule) SlotOf(t time.Time) time.Time {
	if s.Duration <= 0 {
		return t
	}

	return t.Add(-s.Phase).Truncate(s.Duration).Add(s.Phase)
}

// Due says whether a frame arriving at t that a segment may start at
// should start one (§38.2): the current segment's slot has passed, or it
// is over its ceiling.
func (s Schedule) Due(cur *Segment, t time.Time) (due bool, early bool) {
	if cur == nil {
		return true, false
	}
	if s.Duration <= 0 {
		return false, false
	}
	if !t.Before(cur.Slot.Add(s.Duration)) {
		return true, false
	}
	if s.Ceiling > 0 && cur.Len() >= s.Ceiling {
		return true, true
	}

	return false, false
}

// Cutter turns frames into segments for one source (§38.2, §38.9): the
// prefix frame in front of every lamina, a cut only at a frame a lamina
// may start at, and the index at the end of a lamina that has one.
type Cutter struct {
	Schedule func() Schedule
	// Out receives every closed segment; Open every segment as it opens.
	Out  func(*Segment)
	Open func(*Segment)
	Now  func() time.Time
	// Prefix is what the source's laminae start with, the last prefix
	// frame; OnPrefix is told when a new one arrives, so the source keeps
	// it across streams.
	Prefix   func() []byte
	OnPrefix func([]byte)
	// Boundary is asked at every cut on schedule, the end of a segment's
	// slot. True ends the stream's segments there: the segment closes as
	// at any other cut, and the cutter takes nothing more of this stream,
	// whose process is being started again to encode with the agreed
	// profile (§38.5). Nil never ends it.
	Boundary func() bool

	cur *Segment
	// ended says Boundary ended the stream's segments.
	ended bool
	// mu guards stats, which the heartbeat and the stall watch read from
	// goroutines of their own while the capture loop feeds (§38.6). The
	// rest of the cutter is the loop's alone, and mu is never held across
	// a callback.
	mu    sync.Mutex
	stats CutStats
	// last is the data time of the last frame of a raw source, which is
	// where its segment ends when the source stops.
	last time.Time
	// keys are the current segment's key fragments and track the video
	// track they belong to: the index the segment ends with (§23.1).
	keys  []fmp4.KeyAt
	track uint32
}

// CutStats is what the heartbeat reports about the cutting (§38.6).
type CutStats struct {
	Segments  int64
	EarlyCuts int64
	Frames    int64
	Keyframes int64
	Bytes     int64
	LastKey   time.Time
	// KeyInterval is the last measured keyframe interval.
	KeyInterval time.Duration
}

// Stats is a copy of the counters, from any goroutine.
func (c *Cutter) Stats() CutStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.stats
}

func (c *Cutter) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}

	return time.Now()
}

// Feed handles one frame: a prefix frame is kept for the laminae to come,
// a data frame a lamina may start at may start one, and its timestamp is
// the data time when the writer gave one.
func (c *Cutter) Feed(f *Frame) {
	if c.ended {
		return
	}
	t := f.Time
	if t.IsZero() {
		t = c.now()
	}
	if f.Kind == FramePrefix {
		if c.OnPrefix != nil {
			c.OnPrefix(append([]byte(nil), f.Payload...))
		}

		return
	}
	key, frames := f.Key, f.Frames
	if f.Track == 0 {
		// A raw frame: a place the lamina may be cut before, and one
		// frame of the writer's (§38.9).
		key, frames = true, max(frames, 1)
	}
	var now time.Time
	if key {
		now = c.now()
	}
	c.mu.Lock()
	c.stats.Frames += int64(max(frames, 0))
	if key {
		c.stats.Keyframes++
		if !c.stats.LastKey.IsZero() {
			c.stats.KeyInterval = now.Sub(c.stats.LastKey)
		}
		c.stats.LastKey = now
	}
	c.mu.Unlock()
	if key {
		if due, early := c.Schedule().Due(c.cur, t); due {
			if c.cur != nil && !early && c.Boundary != nil && c.Boundary() {
				c.finish(c.cur, t)
				c.cur, c.ended = nil, true

				return
			}
			c.cut(f, t, early)
		}
	}
	if c.cur == nil {
		// Before the first frame a lamina may start at, or before the
		// prefix it needs: nothing playable to keep.
		return
	}
	c.last = t
	if f.Track != 0 {
		c.track = f.Track
		if key {
			c.keys = append(c.keys, fmp4.KeyAt{Time: f.Ticks, Offset: c.cur.Len()})
		}
	}
	c.cur.Write(f.Payload)
	c.mu.Lock()
	c.stats.Bytes += int64(len(f.Payload))
	c.mu.Unlock()
}

// prefix is what a new segment starts with: the last prefix frame. A
// fragmented stream's lamina without its init segment could not play on
// its own and is not started; a raw source may have no prefix at all.
func (c *Cutter) prefix(f *Frame) ([]byte, bool) {
	var p []byte
	if c.Prefix != nil {
		p = c.Prefix()
	}
	if f.Track != 0 && len(p) == 0 {
		return nil, false
	}

	return p, true
}

// cut closes the current segment and opens the next one at this frame.
func (c *Cutter) cut(f *Frame, now time.Time, early bool) {
	prefix, ok := c.prefix(f)
	if !ok {
		return
	}
	if c.cur != nil {
		c.cur.Early = early
		if early {
			c.mu.Lock()
			c.stats.EarlyCuts++
			c.mu.Unlock()
		}
		c.finish(c.cur, now)
	}
	c.cur = newSegment(now, c.Schedule().SlotOf(now), prefix)
	c.mu.Lock()
	c.stats.Segments++
	c.mu.Unlock()
	if c.Open != nil {
		c.Open(c.cur)
	}
}

// finish ends a segment: the index of its key fragments when it has a
// video track, then the close, so a live upload streams the index last.
func (c *Cutter) finish(seg *Segment, ended time.Time) {
	if c.track != 0 {
		seg.Write(fmp4.Mfra(c.track, c.keys))
	}
	c.keys = c.keys[:0]
	seg.Close(ended)
	if c.Out != nil {
		c.Out(seg)
	}
}

// Stop closes the current segment because the source stopped (§15).
func (c *Cutter) Stop() {
	if c.cur == nil {
		return
	}
	c.cur.Stopped = true
	ended := c.now()
	if c.track == 0 && !c.last.IsZero() {
		// A raw source's data ended where its last frame said.
		ended = c.last
	}
	c.finish(c.cur, ended)
	c.cur = nil
}

// Current is the open segment, or nil.
func (c *Cutter) Current() *Segment { return c.cur }

// Ended says Boundary ended the stream's segments: what the stream carries
// from there on is not kept.
func (c *Cutter) Ended() bool { return c.ended }
