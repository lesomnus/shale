package satellite

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
)

// held is a segment the satellite took under `retain: accepted` (§41.9):
// its bytes as they arrive from the producer, in RAM only, read by the
// delivery while they grow, as a live upload reads a producer's segment.
// It is the upload client's Segment, and it releases nothing: the whole
// segment stays until a node commits it, so a failed node is followed by
// the next candidate from the start, as under `committed`.
//
// It has one writer: the latest request to arrive, newest. Bytes are only
// added by append and the segment is only ended by end, both for newest
// alone and both under mu, so from the moment a request has arrived the
// offset it was checked against moves by its own bytes and no other's. A
// request that arrives does not wait for the one before it: what that one
// still reads is refused, and it is ended (§12.2's rule, §41.9).
//
// A segment let go, aborted, takes nothing and is acknowledged no more: each
// is decided under the same mu.
type held struct {
	lamina   pdid.Id
	producer pdid.Id
	// key is the first candidate's, which the producer's requests name.
	key     string
	handoff *api.Handoff
	maxLen  int64
	// began is when the producer's process did, zero when it does not say.
	began time.Time
	// ready is closed once the entry is admitted, or failed to be; err
	// says which.
	ready chan struct{}
	err   error

	mu     sync.Mutex
	cond   *sync.Cond
	chunks [][]byte
	n      int64
	// charged is what the retained pool counts for it: the reservation,
	// then the bytes past it.
	charged int64
	closed  bool
	started time.Time
	ended   time.Time
	// newest is the latest request to arrive that is still open.
	newest *writer
	// acked is the most the producer was told the satellite holds: what
	// is the satellite's to lose.
	acked int64
	// touched is the producer's last request or byte.
	touched time.Time
	// sending is the body of the request to a node that is open, and stands
	// how much the node at each key was last heard to have.
	sending *heldReader
	stands  map[string]int64
	// aborted ends every reader: the segment is let go. delivered says it
	// was because a node has it: it stays the satellite's to answer for,
	// without its bytes, until sweep forgets it.
	aborted   error
	delivered bool
	cancel    context.CancelFunc
	// as is the lamina it is delivered as, where that is another than the one
	// the producer handed over, which bytes of an earlier process of the
	// producer have (§12.5).
	as pdid.Id
}

// deliversAs is the lamina the segment is delivered as.
func (h *held) deliversAs() pdid.Id {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.as != pdid.Nil {
		return h.as
	}

	return h.lamina
}

func (h *held) setAs(id pdid.Id) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.as = id
}

var (
	// errSuperseded ends a request whose segment a newer one took over.
	errSuperseded = errors.New("a newer request took the segment")
	// errLetGo ends a request whose segment the satellite no longer holds.
	errLetGo   = errors.New("the satellite let this segment go")
	errTooLong = errors.New("the segment exceeds max_length")
)

// writer is one open PUT of a segment, as the one that supersedes it, or the
// segment being let go, sees it.
type writer struct{ rc *http.ResponseController }

// arrive makes w's request the segment's writer, and ends the one before it:
// the read of its body it is in, or else its next one.
func (h *held) arrive(w http.ResponseWriter) *writer {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.endWriterLocked()
	h.newest = &writer{rc: http.NewResponseController(w)}

	return h.newest
}

// leave is the end of a request. The connection may carry another request
// next, which a late endWriterLocked would end instead.
func (h *held) leave(w *writer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.newest == w {
		h.newest = nil
	}
}

func (h *held) endWriterLocked() {
	if h.newest != nil {
		h.newest.rc.SetReadDeadline(time.Now())
		h.newest = nil
	}
}

// writableLocked says why w's request may not write the segment, if so.
func (h *held) writableLocked(w *writer) error {
	switch {
	case h.aborted != nil:
		return errLetGo
	case h.newest != w:
		return errSuperseded
	}

	return nil
}

func (h *held) writable(w *writer) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.writableLocked(w)
}

// append takes bytes from w's request, as many as pool has room for past
// what the segment reserved, and answers how many it took.
func (h *held) append(w *writer, b []byte, pool *retained) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.writableLocked(w); err != nil {
		return 0, err
	}
	if h.maxLen > 0 && h.n+int64(len(b)) > h.maxLen {
		return 0, errTooLong
	}
	if over := h.n + int64(len(b)) - h.charged; over > 0 {
		// A part's worth at a time, so a growing segment asks seldom; what
		// the pool has left when it has less.
		got := pool.grow(h.producer, max(over, int64(minReserve)))
		h.charged += got
		if got < over {
			b = b[:int64(len(b))-(over-got)]
		}
	}
	h.writeLocked(b)

	return len(b), nil
}

// heldChunk is how much one allocation holds, as a producer's segment.
const heldChunk = 1 << 20

func newHeld(lamina, producer pdid.Id, key string, h *api.Handoff, maxLen int64, started time.Time) *held {
	v := &held{lamina: lamina, producer: producer, key: key, handoff: h, maxLen: maxLen, started: started, ready: make(chan struct{}), touched: time.Now()}
	v.cond = sync.NewCond(&v.mu)

	return v
}

func (h *held) writeLocked(b []byte) {
	h.n += int64(len(b))
	for len(b) > 0 {
		n := len(h.chunks)
		if n == 0 || len(h.chunks[n-1]) == cap(h.chunks[n-1]) {
			h.chunks = append(h.chunks, make([]byte, 0, heldChunk))
			n++
		}
		last := h.chunks[n-1]
		k := min(len(b), cap(last)-len(last))
		h.chunks[n-1] = append(last, b[:k]...)
		b = b[k:]
	}
	h.touched = time.Now()
	h.cond.Broadcast()
}

// end ends the segment for w's request, which sent its last byte.
func (h *held) end(w *writer, ended time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.writableLocked(w); err != nil {
		return err
	}
	h.closed = true
	if !ended.IsZero() {
		h.ended = ended
	}
	h.cond.Broadcast()

	return nil
}

// letGo lets the segment go, if it was not yet and cond, when given, says so
// under mu: every reader fails from now on, and its writer ends. It answers
// what the pool counted for the segment, and whether it did.
func (h *held) letGo(why error, delivered bool, cond func() bool) (int64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.aborted != nil || cond != nil && !cond() {
		return 0, false
	}
	h.aborted, h.delivered, h.chunks = why, delivered, nil
	h.touched = time.Now()
	h.endWriterLocked()
	h.cond.Broadcast()
	if h.cancel != nil {
		h.cancel()
	}

	return h.charged, true
}

// gone says the satellite does not have the segment, nor gave it to a node.
func (h *held) gone() bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.aborted != nil && !h.delivered
}

// ack records that the producer is told the satellite holds n bytes, all it
// holds when n is negative, and answers them and whether they are the whole
// segment; false when it does not hold them.
func (h *held) ack(n int64) (int64, bool, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.aborted != nil && !h.delivered {
		return 0, false, false
	}
	if n < 0 {
		n = h.n
	}
	h.acked = max(h.acked, n)
	h.touched = time.Now()
	h.cond.Broadcast()

	return n, h.closed && n == h.n, true
}

// awaitAck waits until the producer was told that something is held, and says
// whether it was before the segment was let go or ctx ended.
func (h *held) awaitAck(ctx context.Context) bool {
	stop := context.AfterFunc(ctx, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.cond.Broadcast()
	})
	defer stop()
	h.mu.Lock()
	defer h.mu.Unlock()
	for h.acked == 0 && h.aborted == nil && ctx.Err() == nil {
		h.cond.Wait()
	}

	return h.acked > 0 && h.aborted == nil && ctx.Err() == nil
}

// touch is a request from the producer.
func (h *held) touch() {
	h.mu.Lock()
	h.touched = time.Now()
	h.mu.Unlock()
}

// state is what the satellite holds, whether that is all of it, and what
// it told the producer.
func (h *held) state() (n int64, closed bool, acked int64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.n, h.closed, h.acked
}

func (h *held) Len() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.n
}

func (h *held) Closed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.closed
}

// Released is zero: the satellite keeps the whole segment until a node
// commits it.
func (h *held) Released() int64 { return 0 }
func (h *held) Release(int64)   {}

func (h *held) Span() (time.Time, time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.started, h.ended
}

func (h *held) Epoch() string { return h.handoff.GetAllocation().GetCaptureEpoch() }

// ReaderFrom reads the segment from an offset, blocking for bytes that
// have not arrived and ending when the segment is closed. It is the body of
// a delivery's next request.
func (h *held) ReaderFrom(offset int64) io.Reader {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sending = &heldReader{h: h, off: offset}

	return h.sending
}

// heard is the end of a delivery's request: the node at key has the segment
// below offset, as far as it said.
func (h *held) heard(key string, offset int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sending = nil
	if h.stands == nil {
		h.stands = map[string]int64{}
	}
	h.stands[key] = offset
}

// startedLocked says a node has the start of the segment: it said so, or is
// taking it now. Bytes that a node read and then refused are nobody's.
func (h *held) startedLocked() bool {
	if h.sending != nil && h.sending.off > 0 {
		return true
	}
	for _, n := range h.stands {
		if n > 0 {
			return true
		}
	}

	return false
}

var errPastEnd = errors.New("satellite: offset past the end of the segment")

type heldReader struct {
	h   *held
	off int64
}

func (r *heldReader) Read(p []byte) (int, error) {
	h := r.h
	h.mu.Lock()
	defer h.mu.Unlock()
	for h.aborted == nil && h.n <= r.off {
		if h.closed {
			if h.n < r.off {
				return 0, errPastEnd
			}
			return 0, io.EOF
		}
		h.cond.Wait()
	}
	if h.aborted != nil {
		return 0, h.aborted
	}
	rel := r.off
	var src []byte
	for _, c := range h.chunks {
		if rel < int64(len(c)) {
			src = c[rel:]
			break
		}
		rel -= int64(len(c))
	}
	n := copy(p, src)
	r.off += int64(n)

	return n, nil
}
