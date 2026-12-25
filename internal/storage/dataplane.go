package storage

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"hash/crc32"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
)

// The HTTP data plane (§35.6): resumable uploads (§12.2), idempotent
// (§12.5), commits (§12.4), partial laminae (§15), and reads with Range
// (§17).

// Header names.
const (
	HdrUploadOffset   = "Upload-Offset"
	HdrUploadComplete = "Upload-Complete"
	HdrUploadLength   = "Upload-Length"
	HdrSizeHint       = "Shale-Size-Hint"
	HdrDateStarted    = "Shale-Date-Started"
	HdrDateEnded      = "Shale-Date-Ended"
	HdrIncomplete     = "Shale-Incomplete"
	HdrRetryAfter     = "Retry-After"
	// HdrChecksum carries the lamina's checksum on HEAD, as `crc32c=<hex>`
	// (§30).
	HdrChecksum = "Shale-Checksum"
	// HdrReadConcurrency is on a GET's answer: how many reads the sink's
	// device runs at once (`device_workers`, §24), so a client reading many
	// ranges, the CP's MP4 export, can keep that many in flight.
	HdrReadConcurrency = "Shale-Read-Concurrency"
)

// Limits are the node's admission limits (§12.2, §17.4).
type Limits struct {
	MaxUploads       int
	UploadsPerActor  int
	MaxReadSessions  int
	SessionsPerActor int
	IdleTimeoutMax   time.Duration
	// Chunk is the buffer a request body is copied through.
	Chunk int
	// PartSize is the staging buffer per upload (§12.2); PartBufferPool
	// bounds what every upload holds at once; Buffered keeps O_DIRECT off.
	PartSize       int
	PartBufferPool int64
	Buffered       bool
	// ReadChunk is one READ job's size (§24).
	ReadChunk int
}

// DefaultLimits are §36.1's.
var DefaultLimits = Limits{
	MaxUploads:       64,
	UploadsPerActor:  64,
	MaxReadSessions:  64,
	SessionsPerActor: 16,
	IdleTimeoutMax:   5 * time.Minute,
	PartSize:         16 << 20,
	PartBufferPool:   12 << 30,
	ReadChunk:        4 << 20,
	Chunk:            1 << 20,
}

// upload is one open upload the node tracks in RAM: the file is the only
// durable state, this is bookkeeping for the abandon rule and admission.
//
// mu is the writer's: a request holds it for as long as it writes, and it
// guards every field but refs and newest, which one that does not hold it yet
// needs, and the atomics. Whoever gets mu knows no request is writing.
//
// A key has one upload for as long as anybody refers to it: DataPlane.uploads
// is only added to by enter and only removed from by leave, when the last
// reference goes and no open file is tracked. Only who entered may take mu, so
// two holders of a key's mu are never on two mutexes, and an open file is
// always tracked where the abandon sweep finds it. Commit and abandon do not
// remove the entry: they untrack the file.
type upload struct {
	mu   writerLock
	key  string
	sink *Sink
	// record is of the open file this tracks; nil when there is none.
	record  *api.LaminaRecord
	last    time.Time
	hint    int64
	started *time.Time
	// newest is the latest request to arrive that is still open, writing or
	// waiting for mu, for the next one to supersede (§12.2: one writer per
	// key); guarded by DataPlane.mu.
	newest *putRequest
	// refs counts who entered and has not left; guarded by DataPlane.mu.
	refs int
	// crc is the CRC32C of the bytes up to crcAt, when the record asks for
	// one (§30); crcAt of -1 means it has to be recomputed from the file.
	crc   uint32
	crcAt int64

	// dataStartedMs is the heartbeat snapshot. An upload holds mu throughout
	// live I/O, so metrics must neither read record unsafely nor wait for mu.
	dataStartedMs atomic.Int64
	// onDevice is how far the open file is written, for a request superseded
	// before it got mu to answer with.
	onDevice atomic.Int64
}

func newUpload(sink *Sink, key string) *upload {
	return &upload{mu: make(writerLock, 1), key: key, sink: sink}
}

// writerLock is a mutex that can be given up waiting for.
type writerLock chan struct{}

func (l writerLock) Lock()   { l <- struct{}{} }
func (l writerLock) Unlock() { <-l }

func (l writerLock) TryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

// LockUnless is Lock, or false once done is closed first.
func (l writerLock) LockUnless(done <-chan struct{}) bool {
	select {
	case l <- struct{}{}:
		return true
	case <-done:
		return false
	}
}

// errSuperseded ends a request whose key a newer one took (§12.2).
var errSuperseded = errors.New("a newer request took the key")

// putRequest is one open PUT, as the request that supersedes it sees it.
type putRequest struct {
	rc *http.ResponseController

	// mu makes supersede and arm exclusive, so that arming the idle timeout
	// never undoes the deadline that ended the request.
	mu sync.Mutex
	// superseded is closed, once, by the request that takes the key.
	superseded chan struct{}
}

// supersede ends the request: its wait for the key, the read it is in, or else
// its next one.
func (q *putRequest) supersede() {
	q.mu.Lock()
	defer q.mu.Unlock()
	close(q.superseded)
	q.rc.SetReadDeadline(time.Now())
}

// arm gives the next read of the body its idle timeout, unless the request
// is superseded.
func (q *putRequest) arm(idle time.Duration) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.superseded:
		return errSuperseded
	default:
	}
	q.rc.SetReadDeadline(time.Now().Add(idle))

	return nil
}

// setRecord is called under mu.
func (u *upload) setRecord(record *api.LaminaRecord) {
	u.record = record
	u.dataStartedMs.Store(record.GetDateStartedMs())
}

// track takes on an open file found on the device, with what it may still
// take counted against the sink, unless it is tracked already. It is called
// under mu.
func (u *upload) track(record *api.LaminaRecord, size int64) {
	if u.record == nil {
		u.hint = record.GetSizeHint()
		u.sink.Reserve(u.hint)
	}
	u.setRecord(record)
	u.onDevice.Store(size)
}

// untrack forgets the open file, which is complete or gone. It is called
// under mu.
func (u *upload) untrack() {
	u.sink.Reserve(-u.hint)
	u.hint = 0
	u.crc, u.crcAt = 0, 0
	u.setRecord(nil)
	u.onDevice.Store(0)
}

// DataPlane serves the lamina paths of every sink on this node.
type DataPlane struct {
	node   *Node
	limits Limits
	log    *slog.Logger
	pool   *pool

	mu      sync.Mutex
	uploads map[string]*upload // by sink+key
	// pause, when a test sets it, is called where a node that is killed leaves
	// a file half made or half committed, or where one changes under a read.
	pause    func(at commitStep, key string)
	perActor map[pdid.Id]int
	readers  map[pdid.Id]int
	nReaders int
}

// commitStep is a point between two changes to a lamina's file, or two reads.
type commitStep int

const (
	// stepCreated: the file is there and has no record.
	stepCreated commitStep = iota
	// stepWritten: every byte is in the file, and nothing says so.
	stepWritten
	// stepSynced: the bytes are durable, and the record is still open.
	stepSynced
	// stepRecorded: the record says complete, and that is not durable.
	stepRecorded
	// stepRead is between two reads of a file, or a read and the write that
	// follows from it.
	stepRead
	// stepDated: a file has new dates that the index does not.
	stepDated
)

func (d *DataPlane) paused(at commitStep, key string) {
	if d.pause != nil {
		d.pause(at, key)
	}
}

func newDataPlane(n *Node, l Limits) *DataPlane {
	if l.Chunk <= 0 {
		l.Chunk = DefaultLimits.Chunk
	}
	if l.PartSize < Align {
		l.PartSize = DefaultLimits.PartSize
	}
	l.PartSize = (l.PartSize + Align - 1) &^ (Align - 1)
	if l.PartBufferPool < int64(l.PartSize) {
		l.PartBufferPool = DefaultLimits.PartBufferPool
	}
	if l.ReadChunk < Align {
		l.ReadChunk = DefaultLimits.ReadChunk
	}
	l.ReadChunk = (l.ReadChunk + Align - 1) &^ (Align - 1)

	return &DataPlane{node: n, limits: l, log: n.log, pool: newPool(l.PartBufferPool), uploads: map[string]*upload{}, perActor: map[pdid.Id]int{}, readers: map[pdid.Id]int{}}
}

func (d *DataPlane) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok\n"))
		return
	case strings.HasPrefix(r.URL.Path, "/laminae/"):
	case r.URL.Path == "/reports/export":
		d.exportTiming(w, r)
		return
	default:
		http.NotFound(w, r)
		return
	}

	key := strings.TrimPrefix(r.URL.Path, "/")

	// A browser reads laminae from a page the CP served (§40): the token
	// is in the URL, so any origin may ask, and Range and the headers a
	// player reads back are allowed through.
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges, Last-Modified, "+HdrIncomplete)
	if r.Method == http.MethodOptions {
		w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Range")
		w.Header().Set("Access-Control-Max-Age", "600")
		w.WriteHeader(http.StatusNoContent)
		return
	}

	tok := token.FromHeader(r.Header.Get("Authorization"))
	if tok == "" {
		tok = r.URL.Query().Get("token")
	}
	if tok == "" {
		w.Header().Set("WWW-Authenticate", token.Scheme)
		http.Error(w, "no token", http.StatusUnauthorized)
		return
	}
	c, err := d.node.verifier.Verify(tok)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	var ops []api.TokenOp
	switch r.Method {
	case http.MethodPut:
		ops = []api.TokenOp{api.TokenOp_TOKEN_OP_PUT}
	case http.MethodGet:
		ops = []api.TokenOp{api.TokenOp_TOKEN_OP_GET}
	case http.MethodHead:
		ops = []api.TokenOp{api.TokenOp_TOKEN_OP_PUT, api.TokenOp_TOKEN_OP_GET}
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := token.Check(c, d.node.Id().Bytes(), ops...); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if c.GetLaminaKey() != key {
		http.Error(w, "the token names another key", http.StatusForbidden)
		return
	}

	sinkId, err := pdid.From(c.GetSinkId())
	if err != nil {
		http.Error(w, "the token names no sink", http.StatusForbidden)
		return
	}
	sink := d.node.sinkOf(sinkId)
	if sink == nil || !sink.Serves() {
		d.log.Info("refused: this node does not serve that sink", "sink", sinkId.String(), "key", key)
		d.node.m.refused.Add(r.Context(), 1, reasonAttr("not_served"))
		http.Error(w, "this node does not serve that sink", http.StatusServiceUnavailable)
		return
	}

	if err := sink.Present(); err != nil {
		// Its disk is not there: what is at the path is another one's (§22.2).
		if r.Method == http.MethodPut {
			d.elsewhere(w, sink, key, "sink_gone", err)
			return
		}
		d.node.m.refused.Add(r.Context(), 1, reasonAttr("sink_gone"))
		w.Header().Set(HdrRetryAfter, "30")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	actor, _ := pdid.From(c.GetActor())

	switch r.Method {
	case http.MethodPut:
		d.put(w, r, sink, key, c, actor)
	case http.MethodHead:
		d.head(w, r, sink, key, c)
	case http.MethodGet:
		d.get(w, r, sink, key, c, actor)
	}
}

// parseBool reads a structured-field boolean: ?1 or ?0.
func parseBool(v string) (bool, bool) {
	switch strings.TrimSpace(v) {
	case "?1", "1", "true":
		return true, true
	case "?0", "0", "false":
		return false, true
	}

	return false, false
}

func setBool(h http.Header, name string, v bool) {
	if v {
		h.Set(name, "?1")
	} else {
		h.Set(name, "?0")
	}
}

func (d *DataPlane) uploadKey(sink *Sink, key string) string {
	return sink.Id.String() + "/" + key
}

// admit counts an upload against the sink and the actor (§12.2).
func (d *DataPlane) admit(sink *Sink, actor pdid.Id) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if int(sink.uploads.Load()) >= d.limits.MaxUploads || d.perActor[actor] >= d.limits.UploadsPerActor {
		return false
	}
	sink.uploads.Add(1)
	d.perActor[actor]++
	d.node.m.uploads.Add(context.Background(), 1, sinkAttr(sink))

	return true
}

func (d *DataPlane) release(sink *Sink, actor pdid.Id) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sink.uploads.Add(-1)
	if d.perActor[actor] > 0 {
		d.perActor[actor]--
	}
	d.node.m.uploads.Add(context.Background(), -1, sinkAttr(sink))
}

// enter refers to the key's upload, which stays the key's until leave. A
// request that enters supersedes the one before it; req is nil for one that
// is not a request.
func (d *DataPlane) enter(sink *Sink, key string, req *putRequest) *upload {
	uk := d.uploadKey(sink, key)
	d.mu.Lock()
	defer d.mu.Unlock()
	u, ok := d.uploads[uk]
	if !ok {
		u = newUpload(sink, key)
		d.uploads[uk] = u
	}
	u.refs++
	if req != nil {
		if u.newest != nil {
			u.newest.supersede()
		}
		u.newest = req
	}

	return u
}

// leave ends what enter began, after mu is given back.
func (d *DataPlane) leave(u *upload, req *putRequest) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if req != nil && u.newest == req {
		// The connection may carry another request next, which a late
		// supersede would end instead.
		u.newest = nil
	}
	u.refs--
	// With no reference nobody holds mu, nor can take it before enter.
	if u.refs == 0 && u.record == nil {
		delete(d.uploads, d.uploadKey(u.sink, u.key))
	}
}

// put is the resumable upload (§12.2).
func (d *DataPlane) put(w http.ResponseWriter, r *http.Request, sink *Sink, key string, c *api.TokenClaims, actor pdid.Id) {
	path, err := sink.FilePath(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	offset, err := strconv.ParseInt(strings.TrimSpace(r.Header.Get(HdrUploadOffset)), 10, 64)
	if err != nil || offset < 0 {
		http.Error(w, HdrUploadOffset+" is required", http.StatusBadRequest)
		return
	}
	complete := true
	if v := r.Header.Get(HdrUploadComplete); v != "" {
		b, ok := parseBool(v)
		if !ok {
			http.Error(w, HdrUploadComplete+" must be ?1 or ?0", http.StatusBadRequest)
			return
		}
		complete = b
	}
	var length int64 = -1
	if v := r.Header.Get(HdrUploadLength); v != "" {
		length, err = strconv.ParseInt(v, 10, 64)
		if err != nil || length < 0 {
			http.Error(w, HdrUploadLength+" is not a size", http.StatusBadRequest)
			return
		}
	}
	if length < 0 && r.ContentLength >= 0 && complete {
		length = offset + r.ContentLength
	}
	maxLen := c.GetMaxLength()
	if maxLen > 0 && length > maxLen {
		http.Error(w, fmt.Sprintf("the upload would exceed max_length %d", maxLen), http.StatusRequestEntityTooLarge)
		return
	}

	var hint int64
	if v := r.Header.Get(HdrSizeHint); v != "" {
		h, err := strconv.ParseInt(v, 10, 64)
		if err != nil || h < 0 {
			http.Error(w, HdrSizeHint+": bytes expected, as a number", http.StatusBadRequest)
			return
		}
		hint = h
	}
	if length >= 0 {
		hint = length
	}
	if maxLen > 0 && hint > maxLen {
		hint = maxLen
	}

	var started *time.Time
	if v := r.Header.Get(HdrDateStarted); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			http.Error(w, HdrDateStarted+" is not RFC 3339", http.StatusBadRequest)
			return
		}
		started = &t
	}

	// One writer per key: a new request ends the older one, which flushes
	// its aligned prefix as on a disconnect, and takes its place (§12.2). It
	// is known as the newest before it waits for the older one, so the next
	// ends it wherever it is by then, and the newest never waits for a
	// body.
	req := &putRequest{rc: http.NewResponseController(w), superseded: make(chan struct{})}
	u := d.enter(sink, key, req)
	defer d.leave(u, req)

	if !u.mu.LockUnless(req.superseded) {
		// Superseded before its turn: it took nothing of its body, and the
		// offset is what the writer has on the device by now.
		d.interrupted(w, u.onDevice.Load(), errSuperseded)
		return
	}
	defer u.mu.Unlock()
	u.last = time.Now()
	defer func() { u.last = time.Now() }()

	// What is on disk already.
	f, rec, err := u.reopen(path)
	var cur int64
	admitted := false
	switch {
	case err == nil:
		if rec.GetState() == api.RecordState_RECORD_STATE_COMPLETE {
			// Already complete: the producer may have missed the 201 (§12.5).
			err := d.settle(u, f, path, rec)
			f.Close()
			if errors.Is(err, errDamaged) {
				// Nothing this key has is worth keeping: it starts over.
				u.removeIfDamaged(d)
				w.Header().Set(HdrUploadOffset, "0")
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			if err != nil {
				d.putFailed(w, sink, key, opWrite, -1, err)
				return
			}
			setBool(w.Header(), HdrUploadComplete, true)
			w.Header().Set(HdrUploadOffset, strconv.FormatInt(rec.GetSize(), 10))
			if rec.GetIncomplete() {
				setBool(w.Header(), HdrIncomplete, true)
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		st, err := f.Stat()
		if err != nil {
			f.Close()
			d.putFailed(w, sink, key, opRead, -1, err)
			return
		}
		cur = st.Size()
		if u.record.GetIncomplete() {
			// What is in RAM outlives a mark that could not be written.
			rec = u.record
		}
		// Before anything may refuse the request: the file is open, so the
		// abandon rule has to know of it.
		u.track(rec, cur)
		if rec.GetIncomplete() {
			f.Close()
			d.elsewhere(w, sink, key, "io_error", errSpoiled)
			return
		}
		if offset > 0 {
			d.node.m.resumes.Add(r.Context(), 1, sinkAttr(sink))
		}
		if length >= 0 && rec.GetSizeHint() > 0 && r.Header.Get(HdrUploadLength) != "" && rec.GetSizeHint() != length && rec.GetMode() == api.UploadMode_UPLOAD_MODE_BUFFERED {
			f.Close()
			http.Error(w, "a different Upload-Length for the same key", http.StatusConflict)
			return
		}
	case errors.Is(err, os.ErrNotExist):
		if err := sink.Present(); err != nil {
			d.putFailed(w, sink, key, opWrite, -1, err)
			return
		}
		// A file tracked until now was deleted under the upload.
		u.untrack()
		if offset != 0 {
			w.Header().Set(HdrUploadOffset, "0")
			http.Error(w, "no upload at this key yet", http.StatusConflict)
			return
		}
		if sink.Excluded() {
			d.elsewhere(w, sink, key, "io_error", errors.New("the sink's device failed"))
			return
		}
		if !sink.AcceptsWrites() {
			w.Header().Set(HdrRetryAfter, "30")
			d.node.m.refused.Add(r.Context(), 1, reasonAttr("no_writes"))
			d.log.Info("refused: the sink takes no writes now", "sink", sink.Id.String(), "key", key)
			http.Error(w, "the sink takes no writes now", http.StatusServiceUnavailable)
			return
		}
		if !d.admit(sink, actor) {
			d.atLimit(w, sink, key, actor)
			return
		}
		defer d.release(sink, actor)
		admitted = true

		if err := sink.mkdirs(filepath.Dir(path)); err != nil {
			d.putFailed(w, sink, key, opWrite, -1, err)
			return
		}
		f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			d.putFailed(w, sink, key, opWrite, -1, err)
			return
		}
		if err := sink.Present(); err != nil {
			// Its disk went while the file was made, which may be on what was
			// under it: nothing of this stays there.
			f.Close()
			os.Remove(path)
			for p := filepath.Dir(path); len(p) > len(sink.Path) && os.Remove(p) == nil; {
				p = filepath.Dir(p)
			}
			d.putFailed(w, sink, key, opWrite, -1, err)
			return
		}
		d.paused(stepCreated, key)
		rec = RecordFromToken(c, hint)
		if started != nil {
			rec.SetDateStartedMs(started.UnixMilli())
		}
		if err := WriteRecord(f, rec); err != nil {
			f.Close()
			os.Remove(path)
			d.putFailed(w, sink, key, opWrite, -1, fmt.Errorf("cannot write the record: %w", err))
			return
		}
		if sink.Caps.GetFallocate() && hint > 0 {
			reserve(f, hint)
		}
		u.track(rec, 0)
	case errors.Is(err, ErrNoRecord):
		http.Error(w, "the file has no record", http.StatusConflict)
		return
	default:
		d.putFailed(w, sink, key, opRead, -1, err)
		return
	}
	defer f.Close()

	if offset != cur {
		w.Header().Set(HdrUploadOffset, strconv.FormatInt(cur, 10))
		setBool(w.Header(), HdrUploadComplete, false)
		http.Error(w, "offset mismatch", http.StatusConflict)
		return
	}
	// An upload carried on takes a writer's place as a new one does (§12.2).
	if !admitted {
		if !d.admit(sink, actor) {
			d.atLimit(w, sink, key, actor)
			return
		}
		defer d.release(sink, actor)
	}

	// The running checksum (§30): a node that restarts, or dropped a tail,
	// recomputes it from the file, as MAINT work, before it continues.
	wantCrc := rec.GetCrc32C()
	if wantCrc && u.crcAt != cur {
		crc, err := d.recomputeCrc(r.Context(), sink, f, cur)
		if err != nil {
			d.putFailed(w, sink, key, opRead, cur, fmt.Errorf("checksum: %w", err))
			return
		}
		u.crc, u.crcAt = crc, cur
	}

	// Staging in parts (§12.2, §22.4): the body fills a part buffer that
	// grows on demand; a full one is one aligned write at its offset, with
	// O_DIRECT where the sink can. The idle timeout is on every read.
	idle := time.Duration(c.GetIdleTimeoutSeconds()) * time.Second
	if idle <= 0 || idle > d.limits.IdleTimeoutMax {
		idle = d.limits.IdleTimeoutMax
	}
	// A commit that failed leaves the last, unaligned bytes in the file, and
	// O_DIRECT writes at no such offset.
	df, err := openData(path, sink.Caps.GetOdirect() && !d.limits.Buffered && cur%Align == 0)
	if err != nil {
		d.putFailed(w, sink, key, opWrite, cur, err)
		return
	}
	defer df.Close()
	pt := newPart(d.pool, d.limits.PartSize)
	defer pt.free()
	written := cur  // on the device
	received := cur // including what the part holds
	wrote := func(n int) {
		written += int64(n)
		u.onDevice.Store(written)
	}
	tooLarge := false
	var readErr error
	for {
		if err := pt.room(r.Context(), 1); err != nil {
			readErr = err
			break
		}
		space := pt.space()
		if len(space) == 0 {
			// A full part: one WRITE job at its offset (§24).
			var n int
			err := d.node.onDevice(r.Context(), sink, ClassWrite, int64(pt.aligned()), func() error {
				var err error
				n, err = pt.flush(df, written)

				return err
			})
			if deviceFailed(err) || noSpace(err) {
				// Not an interruption: it would fail again.
				u.crcAt = -1
				d.putFailed(w, sink, key, opWrite, written, err)
				return
			}
			if err != nil {
				readErr = err
				break
			}
			wrote(n)
			continue
		}
		if err := req.arm(idle); err != nil {
			readErr = err
			break
		}
		n, err := r.Body.Read(space)
		if n > 0 {
			if maxLen > 0 && received+int64(n) > maxLen {
				tooLarge = true
				n = int(maxLen - received)
			}
			if wantCrc {
				u.crc = crc32.Update(u.crc, castagnoli, space[:n])
				u.crcAt += int64(n)
			}
			pt.n += n
			received += int64(n)
			u.last = time.Now()
			if tooLarge {
				break
			}
			// A live upload past its hint: another extent, so the lamina
			// stays in at most a few pieces (§12.2).
			if u.hint > 0 && received > u.hint {
				extra := u.record.GetSizeHint()
				if extra < int64(d.limits.PartSize) {
					extra = int64(d.limits.PartSize)
				}
				if maxLen > 0 && u.hint+extra > maxLen {
					extra = maxLen - u.hint
				}
				if extra > 0 {
					if sink.Caps.GetFallocate() {
						reserve(f, u.hint+extra)
					}
					sink.Reserve(extra)
					u.hint += extra
				}
			}
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}

	if tooLarge {
		// Beyond max_length: the node treats the upload as abandoned at once
		// (§12.5), with what it holds on the device.
		n, err := pt.flushAll(df, f, written)
		wrote(n)
		d.node.failed(sink, opWrite, err)
		d.abandon(u, f, written, "413")
		http.Error(w, "the upload exceeds max_length", http.StatusRequestEntityTooLarge)
		return
	}
	if readErr != nil {
		// A broken connection, a newer request on the key, or the node
		// stopping under the request: the aligned prefix reaches the
		// device, the rest is dropped and
		// re-sent; the upload stays resumable. The checksum covered the
		// dropped tail: recomputed on resume. The answer says so, with the
		// offset to resume from: a handler that returned without one would
		// answer 200, and a producer still connected would take the
		// segment as stored (§12.5).
		n, err := pt.flush(df, written)
		wrote(n)
		d.node.failed(sink, opWrite, err)
		u.crcAt = -1
		d.log.Debug("upload interrupted", "key", key, "offset", written, "err", readErr.Error())
		d.interrupted(w, written, readErr)
		return
	}

	if !complete {
		// The flush point: the aligned prefix is on the device, and the
		// offset says so; the tail is the producer's to send again (§12.2).
		var n int
		err := d.node.onDevice(r.Context(), sink, ClassWrite, int64(pt.aligned()), func() error {
			var err error
			n, err = pt.flush(df, written)

			return err
		})
		if err != nil {
			u.crcAt = -1
			d.putFailed(w, sink, key, opWrite, written, err)
			return
		}
		wrote(n)
		if written != received {
			u.crcAt = -1
		}
		w.Header().Set(HdrUploadOffset, strconv.FormatInt(written, 10))
		setBool(w.Header(), HdrUploadComplete, false)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// The last part, to the byte, as one WRITE job; then the commit.
	var n int
	err = d.node.onDevice(r.Context(), sink, ClassWrite, int64(pt.n), func() error {
		var err error
		n, err = pt.flushAll(df, f, written)

		return err
	})
	wrote(n)
	if deviceFailed(err) || noSpace(err) {
		u.crcAt = -1
		d.putFailed(w, sink, key, opWrite, written, err)
		return
	}
	if err != nil {
		// The device would not take it (the node is stopping): what is
		// held reaches the device as on a disconnect, and the upload stays
		// open for the producer to finish elsewhere or later.
		k, ferr := pt.flush(df, written)
		wrote(k)
		d.node.failed(sink, opWrite, ferr)
		u.crcAt = -1
		d.log.Info("refused: the device would not take the last part", "sink", sink.Id.String(), "key", key, "err", err.Error())
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	d.paused(stepWritten, key)

	// Complete: the end of this body is the end of the lamina (§12.4).
	var ended *time.Time
	if v := r.Header.Get(HdrDateEnded); v != "" {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			ended = &t
		}
	}
	if ended == nil {
		if v := r.Trailer.Get(HdrDateEnded); v != "" {
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
				ended = &t
			}
		}
	}
	if err := d.commit(u, f, written, ended, false); err != nil {
		d.putFailed(w, sink, key, opWrite, written, err)
		return
	}
	w.Header().Set(HdrUploadOffset, strconv.FormatInt(written, 10))
	setBool(w.Header(), HdrUploadComplete, true)
	w.WriteHeader(http.StatusCreated)
}

// interrupted answers a request that ended before its body did, with the
// offset to resume from (§12.5).
func (d *DataPlane) interrupted(w http.ResponseWriter, offset int64, why error) {
	w.Header().Set(HdrUploadOffset, strconv.FormatInt(offset, 10))
	setBool(w.Header(), HdrUploadComplete, false)
	w.Header().Set(HdrRetryAfter, "1")
	http.Error(w, "the upload was interrupted: "+why.Error(), http.StatusServiceUnavailable)
}

// atLimit refuses a request for want of a writer's place (§12.2).
func (d *DataPlane) atLimit(w http.ResponseWriter, sink *Sink, key string, actor pdid.Id) {
	w.Header().Set(HdrRetryAfter, "10")
	d.node.m.refused.Add(context.Background(), 1, reasonAttr("upload_limit"))
	d.log.Info("refused: at the upload limit", "sink", sink.Id.String(), "key", key, "uploads", sink.uploads.Load(), "actor", actor.String())
	http.Error(w, "at the upload limit", http.StatusServiceUnavailable)
}

var (
	// errSpoiled is an upload whose bytes the device may not have kept.
	errSpoiled = errors.New("the device failed to keep this upload")
	// errDamaged is a complete file of another size than its record says.
	errDamaged = errors.New("the file is not what its record says")
)

// reopen opens the key's file with its record. A file with neither a record nor
// a byte is what a node killed as it made the file leaves: it is removed, and
// there is none. It is called under mu, so nobody is making one now.
func (u *upload) reopen(path string) (*os.File, *api.LaminaRecord, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, nil, err
	}
	rec, err := ReadRecord(f)
	if err == nil {
		return f, rec, nil
	}
	defer f.Close()
	if !errors.Is(err, ErrNoRecord) {
		return nil, nil, err
	}
	st, serr := f.Stat()
	if serr != nil {
		return nil, nil, serr
	}
	if st.Size() > 0 {
		return nil, nil, err
	}
	if err := os.Remove(path); err != nil {
		return nil, nil, err
	}

	return nil, nil, os.ErrNotExist
}

// commit finalizes an open file (§12.4, §12.1 steps 8-10): the bytes are made
// durable, then the record says complete, then the record and the file's name
// are made durable, and only then does anybody hear of it, the index first. So
// a record that says complete is of bytes that are on the device, whenever the
// node or the machine stops.
//
// An error leaves the upload open, here and in the file. After a failed fsync
// what the file holds is not known, and the next fsync would not say so again:
// the upload is spoiled.
func (d *DataPlane) commit(u *upload, f *os.File, size int64, ended *time.Time, incomplete bool) error {
	sink := u.sink
	if err := sink.Present(); err != nil {
		return err
	}
	// A copy: the upload's own stays open until all of it is done.
	rec := proto.Clone(u.record).(*api.LaminaRecord)
	if err := f.Truncate(size); err != nil {
		return err
	}
	if sink.Caps.GetFallocate() && u.hint > size {
		unreserve(f, size, u.hint)
	}
	if err := f.Sync(); err != nil {
		d.spoil(u, f)
		return err
	}
	d.paused(stepSynced, u.key)

	if rec.GetCrc32C() && u.crcAt == size {
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], u.crc)
		rec.SetChecksum(sum[:])
	}
	now := time.Now().UTC()
	rec.SetState(api.RecordState_RECORD_STATE_COMPLETE)
	rec.SetSize(size)
	rec.SetIncomplete(incomplete)
	if ended != nil && !incomplete {
		rec.SetDateEndedMs(ended.UnixMilli())
	}
	if err := WriteRecord(f, rec); err != nil {
		return err
	}
	d.paused(stepRecorded, u.key)
	err := f.Sync()
	if err == nil {
		err = sink.syncName(filepath.Dir(f.Name()))
	}
	if err != nil {
		d.spoil(u, f)
		return err
	}
	u.untrack()

	d.node.m.committed.Add(context.Background(), 1, metric.WithAttributes(attribute.String("sink", sink.Id.String()), attribute.Bool("incomplete", incomplete)))
	d.node.m.bytes.Add(context.Background(), size, sinkAttr(sink))
	d.node.committedBytes.Add(size)

	e := EntryOf(u.key, rec, size, now)
	sink.Index.Add(e)

	d.node.outbox.Push(api.Event_builder{Stored: storedEvent(sink, e, now)}.Build())

	return nil
}

// spoil marks an open upload the device may not have kept: its record stays
// open and says incomplete, which nothing else does. No request completes it
// then; the abandon rule makes of it what it can, an incomplete lamina at most.
// The mark in RAM holds where the file does not take it.
func (d *DataPlane) spoil(u *upload, f *os.File) {
	rec := proto.Clone(u.record).(*api.LaminaRecord)
	rec.SetIncomplete(true)
	u.setRecord(rec)
	if err := WriteRecord(f, rec); err != nil {
		d.log.Warn("mark a spoiled upload", "key", u.key, "err", err.Error())
	}
}

// settle makes sure of a file whose record says complete before its producer
// is told so. In the index, it is: a commit put it there, or the scan did, once
// all the last run wrote was durable. Otherwise the last run may have been
// killed before it was, or this one's commit may have failed: the first is made
// durable now, and is a commit whose event nobody sent; the second is none. It
// is called under mu.
func (d *DataPlane) settle(u *upload, f *os.File, path string, rec *api.LaminaRecord) error {
	sink := u.sink
	if _, ok := sink.Index.Get(u.key); ok {
		return nil
	}
	if u.record != nil {
		return errSpoiled
	}
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() != rec.GetSize() {
		return errDamaged
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := sink.syncName(filepath.Dir(path)); err != nil {
		return err
	}
	e := EntryOf(u.key, rec, st.Size(), st.ModTime())
	if sink.Index.addNew(e) {
		d.node.outbox.Push(api.Event_builder{Stored: storedEvent(sink, e, e.Committed)}.Build())
	}

	return nil
}

// stat reads a file's record and then its size, for who does not have the key.
// In this order a commit in between is seen as an open file, and a complete one
// has all its bytes. The size comes with ErrNoRecord too.
func (d *DataPlane) stat(path, key string) (*api.LaminaRecord, os.FileInfo, error) {
	rec, err := ReadRecordPath(path)
	if err != nil && !errors.Is(err, ErrNoRecord) {
		return nil, nil, err
	}
	d.paused(stepRead, key)
	st, serr := os.Stat(path)
	if serr != nil {
		return nil, nil, serr
	}

	return rec, st, err
}

// settleKey is settle for who does not have the key.
func (d *DataPlane) settleKey(ctx context.Context, sink *Sink, key, path string) error {
	if _, ok := sink.Index.Get(key); ok {
		return nil
	}

	return d.node.withKey(ctx, sink, key, func(u *upload) error {
		f, rec, err := u.reopen(path)
		if err != nil {
			return err
		}
		defer f.Close()
		if rec.GetState() != api.RecordState_RECORD_STATE_COMPLETE {
			return errSpoiled
		}

		return d.settle(u, f, path, rec)
	})
}

func storedEvent(sink *Sink, e *Entry, committed time.Time) *api.LaminaStored {
	ev := api.LaminaStored_builder{
		LaminaId:      e.Record.GetLaminaId(),
		AttemptId:     e.Record.GetAttemptId(),
		SinkId:        sink.Id.Bytes(),
		LaminaKey:     e.Key,
		Size:          e.Size,
		Incomplete:    e.Incomplete,
		DateCommitted: timestamppb.New(committed),
		SourceId:      e.Record.GetSourceId(),
		Checksum:      e.Record.GetChecksum(),
		Record:        e.Record,
	}
	if !e.Started.IsZero() {
		ev.DateStarted = timestamppb.New(e.Started)
	}
	if !e.Ended.IsZero() {
		ev.DateEnded = timestamppb.New(e.Ended)
	}

	return ev.Build()
}

// abandon applies the abandon rule to an open upload (§15, §12.5): a live
// one is finalized incomplete, a buffered one is deleted and reported.
func (d *DataPlane) abandon(u *upload, f *os.File, size int64, why string) {
	sink := u.sink
	rec := u.record
	if rec.GetMode() == api.UploadMode_UPLOAD_MODE_BUFFERED || size == 0 {
		path, _ := sink.FilePath(u.key)
		if f != nil {
			f.Close()
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			// Still there, and still tracked: the next sweep has it again.
			d.node.failed(sink, opWrite, err)
			d.log.Warn("remove abandoned", "key", u.key, "err", err.Error())
			return
		}
		u.untrack()
		d.node.outbox.Push(api.Event_builder{Missing: api.LaminaMissing_builder{
			SinkId:       sink.Id.Bytes(),
			LaminaKey:    u.key,
			LaminaId:     rec.GetLaminaId(),
			AttemptId:    rec.GetAttemptId(),
			Reason:       api.MissingReason_MISSING_REASON_ABANDONED,
			DateObserved: timestamppb.Now(),
		}.Build()}.Build())
		d.log.Info("abandoned buffered upload deleted", "key", u.key, "why", why)
		d.node.m.abandoned.Add(context.Background(), 1, abandonAttr("deleted", why))
		return
	}

	own := false
	if f == nil {
		path, _ := sink.FilePath(u.key)
		var err error
		f, err = os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			d.node.failed(sink, opRead, err)
			return
		}
		own = true
	}
	if own {
		defer f.Close()
	}
	if err := d.commit(u, f, size, nil, true); err != nil {
		d.node.failed(sink, opWrite, err)
		d.log.Warn("finalize incomplete", "key", u.key, "err", err.Error())
		return
	}
	d.log.Info("abandoned live upload finalized incomplete", "key", u.key, "size", size, "why", why)
	d.node.m.abandoned.Add(context.Background(), 1, abandonAttr("finalized_incomplete", why))
}

// head answers the upload offset and completeness, or the lamina's
// metadata (§12.2).
func (d *DataPlane) head(w http.ResponseWriter, r *http.Request, sink *Sink, key string, c *api.TokenClaims) {
	path, err := sink.FilePath(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	rec, st, err := d.stat(path, key)
	if errors.Is(err, os.ErrNotExist) {
		err = sink.verify()
		if err == nil {
			w.Header().Set(HdrUploadOffset, "0")
			setBool(w.Header(), HdrUploadComplete, false)
			if c.GetOp() == api.TokenOp_TOKEN_OP_GET {
				d.missing(sink, key, c)
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}
	switch {
	case errors.Is(err, ErrNoRecord) && st.Size() == 0:
		// Made and not recorded: no upload yet, which a PUT begins (reopen).
		w.Header().Set(HdrUploadOffset, "0")
		setBool(w.Header(), HdrUploadComplete, false)
		w.WriteHeader(http.StatusNotFound)
		return
	case errors.Is(err, ErrNoRecord):
		http.Error(w, "the file has no record", http.StatusConflict)
		return
	case err != nil:
		d.unreadable(w, sink, key, err)
		return
	}
	complete := rec.GetState() == api.RecordState_RECORD_STATE_COMPLETE
	if complete && st.Size() != rec.GetSize() {
		d.unreadable(w, sink, key, errDamaged)
		return
	}
	if complete && c.GetOp() == api.TokenOp_TOKEN_OP_PUT {
		// To the producer this is as good as a 201.
		if err := d.settleKey(r.Context(), sink, key, path); err != nil {
			d.unreadable(w, sink, key, err)
			return
		}
	}
	setBool(w.Header(), HdrUploadComplete, complete)
	w.Header().Set(HdrUploadOffset, strconv.FormatInt(st.Size(), 10))
	if sum := rec.GetChecksum(); len(sum) == 4 {
		w.Header().Set(HdrChecksum, "crc32c="+hex.EncodeToString(sum))
	}
	if complete {
		w.Header().Set("Content-Length", strconv.FormatInt(st.Size(), 10))
		w.Header().Set(HdrUploadLength, strconv.FormatInt(st.Size(), 10))
		if rec.GetIncomplete() {
			setBool(w.Header(), HdrIncomplete, true)
		}
	} else if rec.GetSizeHint() > 0 {
		w.Header().Set(HdrUploadLength, strconv.FormatInt(rec.GetSizeHint(), 10))
	}
	w.WriteHeader(http.StatusOK)
}

// get serves a complete lamina with Range (§17).
func (d *DataPlane) get(w http.ResponseWriter, r *http.Request, sink *Sink, key string, c *api.TokenClaims, actor pdid.Id) {
	path, err := sink.FilePath(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	e, ok := sink.Index.Get(key)
	var size int64
	var mod time.Time
	if ok {
		size, mod = e.Size, e.Committed
	} else {
		rec, st, err := d.stat(path, key)
		if err != nil && !errors.Is(err, ErrNoRecord) {
			d.unopened(w, sink, key, c, err)
			return
		}
		if err != nil || rec.GetState() != api.RecordState_RECORD_STATE_COMPLETE {
			http.Error(w, "not complete", http.StatusNotFound)
			return
		}
		if st.Size() != rec.GetSize() {
			d.unreadable(w, sink, key, errDamaged)
			return
		}
		size, mod = st.Size(), st.ModTime()
	}

	d.mu.Lock()
	if d.nReaders >= d.limits.MaxReadSessions || d.readers[actor] >= d.limits.SessionsPerActor {
		d.mu.Unlock()
		w.Header().Set(HdrRetryAfter, "5")
		d.node.m.refused.Add(r.Context(), 1, reasonAttr("read_limit"))
		http.Error(w, "at the read session limit", http.StatusServiceUnavailable)
		return
	}
	d.nReaders++
	d.readers[actor]++
	d.node.m.reads.Add(context.Background(), 1, sinkAttr(sink))
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.nReaders--
		d.readers[actor]--
		d.node.m.reads.Add(context.Background(), -1, sinkAttr(sink))
		d.mu.Unlock()
	}()

	// Reads go through the device in chunks of read_chunk, with O_DIRECT
	// where the sink can, so a long export takes its turns like everyone
	// (§17, §24).
	f, err := openRead(path, sink.Caps.GetOdirect() && !d.limits.Buffered)
	if err != nil {
		d.unopened(w, sink, key, c, err)
		return
	}
	defer f.Close()
	var timing readTiming
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	cr := &chunkReader{f: f, size: size, chunk: d.limits.ReadChunk, ahead: sink.ReadAhead, ctx: ctx, read: func(ctx context.Context, off int64, b []byte) (int, time.Duration, error) {
		var n int
		var ran time.Duration
		submitted := time.Now()
		err := d.node.onDevice(ctx, sink, ClassRead, int64(len(b)), func() error {
			start := time.Now()
			defer func() { ran = time.Since(start) }()
			var err error
			n, err = f.ReadAt(b, off)
			if err == io.EOF {
				err = nil
			}

			return err
		})
		took := time.Since(submitted)
		timing.add(took-ran, ran, int64(n))
		d.node.failed(sink, opRead, err)
		if errors.Is(err, ErrBacklog) {
			return 0, took, err
		}

		return n, took, err
	}}

	cr.limit = rangeEnd(r.Header.Get("Range"), size)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cache-Control", "private, max-age=0")
	w.Header().Set(HdrReadConcurrency, strconv.Itoa(max(1, sink.DeviceWorkers)))
	began := time.Now()
	cw := &countingWriter{ResponseWriter: w}
	http.ServeContent(cw, r, "", mod, cr)
	elapsed := time.Since(began)
	// Reads still ahead are not wanted: taken back if queued, awaited if
	// running, before their time is counted.
	cancel()
	cr.wait()
	d.node.m.readLatency.Record(context.Background(), float64(elapsed.Microseconds())/1000, sinkAttr(sink))
	timing.record(context.Background(), d.node.m, sink, elapsed, cr.stall, cw.n)
	if r.Context().Err() != nil {
		// The client went away before the end: a read it gave up on.
		d.node.m.readsAborted.Add(context.Background(), 1, sinkAttr(sink))
	}
}

// castagnoli is CRC32C's polynomial table.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// recomputeCrc is the CRC32C of the first `n` bytes of the file, read in
// chunks as MAINT work on the device (§30).
func (d *DataPlane) recomputeCrc(ctx context.Context, sink *Sink, f *os.File, n int64) (uint32, error) {
	var crc uint32
	buf := make([]byte, d.limits.ReadChunk)
	for off := int64(0); off < n; {
		want := int64(len(buf))
		if n-off < want {
			want = n - off
		}
		var got int
		err := d.node.onDevice(ctx, sink, ClassMaint, want, func() error {
			var err error
			got, err = f.ReadAt(buf[:want], off)
			if err == io.EOF {
				err = nil
			}

			return err
		})
		if err != nil {
			return 0, err
		}
		if got == 0 {
			break
		}
		crc = crc32.Update(crc, castagnoli, buf[:got])
		off += int64(got)
	}

	return crc, nil
}

// openRead opens a complete lamina for reading, with O_DIRECT where it
// works; the chunk reader keeps its reads aligned.
func openRead(path string, direct bool) (*os.File, error) {
	flag := os.O_RDONLY
	if direct {
		flag |= syscall.O_DIRECT
	}
	f, err := os.OpenFile(path, flag, 0)
	if err != nil && direct {
		return os.Open(path)
	}

	return f, err
}

// chunkReader is an io.ReadSeeker over a file whose reads are whole
// aligned chunks through the device, holding one chunk at a time, and with
// ahead set, the next ones read in advance (§17.3).
type chunkReader struct {
	f     *os.File
	size  int64
	chunk int
	// read reads b at off through the device and says how long that took,
	// queued and reading.
	read func(ctx context.Context, off int64, b []byte) (int, time.Duration, error)
	// limit, when set, is where the one requested range ends. A device read
	// that starts before it stops there (aligned up) instead of taking a
	// whole chunk: a short range costs its own bytes, not a chunk's.
	limit int64
	// ahead is how many chunks past the one being sent are read in advance;
	// zero reads each when it is needed. ctx is theirs, and the reads'.
	ahead int
	ctx   context.Context

	pos    int64
	buf    []byte
	bufOff int64
	raw    []byte
	// stall is how long Read waited on the device: the reads it made, and
	// those ahead it had to wait for.
	stall time.Duration
	// pending are the reads ahead, in file order; spare are buffers to
	// reuse for them.
	pending []*readAhead
	spare   [][]byte
	running sync.WaitGroup
}

// readAhead is one chunk read in advance; done closes when it ends.
type readAhead struct {
	start int64
	raw   []byte
	b     []byte
	n     int
	err   error
	done  chan struct{}
}

func (c *chunkReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += c.pos
	case io.SeekEnd:
		offset += c.size
	default:
		return 0, errors.New("bad whence")
	}
	if offset < 0 {
		return 0, errors.New("negative offset")
	}
	c.pos = offset

	return offset, nil
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if c.pos >= c.size {
		return 0, io.EOF
	}
	if c.buf == nil || c.pos < c.bufOff || c.pos >= c.bufOff+int64(len(c.buf)) {
		if err := c.fill(c.pos &^ (Align - 1)); err != nil {
			return 0, err
		}
		if len(c.buf) == 0 {
			return 0, io.EOF
		}
	}
	n := copy(p, c.buf[c.pos-c.bufOff:])
	c.pos += int64(n)

	return n, nil
}

// fill makes the aligned chunk at start the one held: the read ahead for
// it when there is one that succeeded, else a read now. Then it starts the
// reads ahead of it.
func (c *chunkReader) fill(start int64) error {
	var b []byte
	var n int
	a := c.take(start)
	if a != nil {
		waited := time.Now()
		<-a.done
		c.stall += time.Since(waited)
		if a.err == nil {
			if c.raw != nil {
				c.spare = append(c.spare, c.raw)
			}
			c.raw, b, n = a.raw, a.b, a.n
		}
	}
	if b == nil {
		// Nothing ahead for it, or that read failed (a full queue, say):
		// read it now, as without reads ahead. Reads ahead of another
		// chunk are of no use after a seek.
		if a == nil {
			c.drop()
		}
		want := c.span(start, c.pos)
		if c.raw == nil || cap(c.raw) < want+Align {
			c.raw = make([]byte, want+Align)
		}
		b = alignIn(c.raw, want)
		var took time.Duration
		var err error
		n, took, err = c.read(c.ctx, start, b)
		c.stall += took
		if err != nil {
			return err
		}
	}
	if int64(n) > c.size-start {
		n = int(c.size - start)
	}
	c.buf, c.bufOff = b[:n], start
	if n > 0 && n == len(b) {
		c.startAhead(start + int64(n))
	}

	return nil
}

// span is how much a read at aligned start takes, for a reader at pos: a
// chunk, or less up to the requested range's end or the file's, aligned up.
func (c *chunkReader) span(start, pos int64) int {
	want := c.chunk
	if c.limit > pos && c.limit-start < int64(want) {
		want = int((c.limit - start + Align - 1) &^ (Align - 1))
	}
	if rem := c.size - start; rem < int64(want) {
		want = int((rem + Align - 1) &^ (Align - 1))
	}

	return want
}

// startAhead keeps up to ahead chunks from next on being read, none past
// the requested range or the file.
func (c *chunkReader) startAhead(next int64) {
	if c.ahead <= 0 {
		return
	}
	end := c.size
	if c.limit > 0 && c.limit < end {
		end = c.limit
	}
	if k := len(c.pending); k > 0 {
		last := c.pending[k-1]
		next = last.start + int64(len(last.b))
	}
	for len(c.pending) < c.ahead && next < end {
		want := c.span(next, next)
		var raw []byte
		if k := len(c.spare); k > 0 && cap(c.spare[k-1]) >= want+Align {
			raw, c.spare = c.spare[k-1], c.spare[:k-1]
		} else {
			raw = make([]byte, want+Align)
		}
		a := &readAhead{start: next, raw: raw, b: alignIn(raw, want), done: make(chan struct{})}
		c.pending = append(c.pending, a)
		c.running.Add(1)
		go func() {
			defer c.running.Done()
			defer close(a.done)
			a.n, _, a.err = c.read(c.ctx, a.start, a.b)
		}()
		next += int64(want)
	}
}

// take is the read ahead for the chunk at start, if it is the next one.
func (c *chunkReader) take(start int64) *readAhead {
	if len(c.pending) == 0 || c.pending[0].start != start {
		return nil
	}
	a := c.pending[0]
	c.pending = c.pending[1:]

	return a
}

// drop forgets the reads ahead: a seek elsewhere made them useless. Their
// buffers are not reused, since a running read may still fill them.
func (c *chunkReader) drop() {
	c.pending = nil
}

// wait waits for the reads ahead still running; cancel their context
// first to take back the queued ones.
func (c *chunkReader) wait() {
	c.running.Wait()
}

// alignIn is want bytes of raw starting at an Align boundary.
func alignIn(raw []byte, want int) []byte {
	off := Align - int(uintptr(unsafePointer(raw))%Align)
	if off == Align {
		off = 0
	}

	return raw[off : off+want]
}

// unopened answers a read whose file could not be opened. Only a file that is
// not there, on a sink that is, is missing (§14): the CP takes a missing file's
// lamina for lost. Any other error says nothing about the file.
func (d *DataPlane) unopened(w http.ResponseWriter, sink *Sink, key string, c *api.TokenClaims, err error) {
	if errors.Is(err, os.ErrNotExist) {
		if err = sink.verify(); err == nil {
			d.missing(sink, key, c)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
	}
	d.unreadable(w, sink, key, err)
}

// missing reports a key a valid token named that this node does not have
// (§14).
func (d *DataPlane) missing(sink *Sink, key string, c *api.TokenClaims) {
	d.node.outbox.Push(api.Event_builder{Missing: api.LaminaMissing_builder{
		SinkId:       sink.Id.Bytes(),
		LaminaKey:    key,
		LaminaId:     c.GetRecord().GetLaminaId(),
		AttemptId:    c.GetAttemptId(),
		Reason:       api.MissingReason_MISSING_REASON_NOT_FOUND,
		DateObserved: timestamppb.Now(),
	}.Build()}.Build())
}

// sweepAbandoned applies the abandon rule to uploads idle past their
// abandon_timeout with no request open (§12.2, §15).
func (d *DataPlane) sweepAbandoned(ctx context.Context) {
	d.mu.Lock()
	var us []*upload
	for _, u := range d.uploads {
		u.refs++
		us = append(us, u)
	}
	d.mu.Unlock()

	now := time.Now()
	for _, u := range us {
		if u.sink.Present() == nil && u.mu.TryLock() {
			d.sweep(u, now)
			u.mu.Unlock()
		}
		d.leave(u, nil)
	}
}

// sweep applies the abandon rule to one upload, under its mu.
func (d *DataPlane) sweep(u *upload, now time.Time) {
	if u.record == nil {
		return
	}
	timeout := time.Duration(u.record.GetAbandonTimeoutSeconds()) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	if now.Sub(u.last) < timeout {
		return
	}
	path, _ := u.sink.FilePath(u.key)
	st, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && u.sink.verify() == nil {
			u.untrack()
		}
		d.node.failed(u.sink, opRead, err)
		return
	}
	d.abandon(u, nil, st.Size(), "abandon_timeout")
}

// adoptOpen applies the abandon rule to open files the startup scan found
// (§12.2): they are left alone until idle for their abandon_timeout. The node
// serves during the scan (§29), so a request may have come to a file since:
// one that has the key tracks the file itself.
func (d *DataPlane) adoptOpen(sink *Sink, open []OpenFile) {
	for _, o := range open {
		u := d.enter(sink, o.Key, nil)
		if u.mu.TryLock() {
			u.adopt(o)
			u.mu.Unlock()
		}
		d.leave(u, nil)
	}
}

// adopt tracks a file the scan found open, unless it is tracked, complete or
// gone by now. It is called under mu.
func (u *upload) adopt(o OpenFile) {
	if u.record != nil {
		return
	}
	path, err := u.sink.FilePath(o.Key)
	if err != nil {
		return
	}
	rec, err := ReadRecordPath(path)
	if err != nil || rec.GetState() != api.RecordState_RECORD_STATE_OPEN {
		return
	}
	u.last = o.Modified
	u.track(rec, o.Size)
}

// removeEmpty removes the files the startup scan found with neither a record
// nor a byte, if they still are that: a node killed as it made them left them.
func (d *DataPlane) removeEmpty(ctx context.Context, sink *Sink, keys []string) {
	for _, key := range keys {
		path, err := sink.FilePath(key)
		if err != nil {
			continue
		}
		u := d.enter(sink, key, nil)
		if !u.mu.LockUnless(ctx.Done()) {
			d.leave(u, nil)
			return
		}
		// reopen removes such a file.
		if f, _, err := u.reopen(path); err == nil {
			f.Close()
		}
		u.mu.Unlock()
		d.leave(u, nil)
	}
}

// removeDamaged removes and reports the complete files whose size disagrees
// with their record (§12.3), of those the startup scan suspects. The scan read
// them while the node served, so each is judged again under its key's upload:
// with mu held no request writes the file or makes another in its place.
func (d *DataPlane) removeDamaged(ctx context.Context, sink *Sink, keys []string) {
	for _, key := range keys {
		u := d.enter(sink, key, nil)
		if !u.mu.LockUnless(ctx.Done()) {
			d.leave(u, nil)
			return
		}
		u.removeIfDamaged(d)
		u.mu.Unlock()
		d.leave(u, nil)
	}
}

// removeIfDamaged is called under mu.
func (u *upload) removeIfDamaged(d *DataPlane) {
	path, err := u.sink.FilePath(u.key)
	if err != nil {
		return
	}
	rec, err := ReadRecordPath(path)
	if err != nil || rec.GetState() != api.RecordState_RECORD_STATE_COMPLETE {
		return
	}
	st, err := os.Lstat(path)
	if err != nil || st.Size() == rec.GetSize() {
		return
	}
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// The CP deleted it, which is reported as that.
			return
		}
		d.log.Warn("remove damaged", "key", u.key, "err", err.Error())
	}
	d.node.outbox.Push(api.Event_builder{Missing: api.LaminaMissing_builder{
		SinkId: u.sink.Id.Bytes(), LaminaKey: u.key, LaminaId: rec.GetLaminaId(), AttemptId: rec.GetAttemptId(),
		Reason: api.MissingReason_MISSING_REASON_DAMAGED, DateObserved: timestamppb.Now(),
	}.Build()}.Build())
}

// uploadAges is, per sink, how far behind the wall clock the data time of
// its oldest open upload is (§31): the live lag.
func (d *DataPlane) uploadAges(now time.Time) map[*Sink]time.Duration {
	out := map[*Sink]time.Duration{}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, u := range d.uploads {
		ms := u.dataStartedMs.Load()
		if ms <= 0 {
			continue
		}
		age := now.Sub(time.UnixMilli(ms))
		if age > out[u.sink] {
			out[u.sink] = age
		}
	}

	return out
}

// rangeEnd is where a request for one byte range ends, or 0 when it asks for
// the whole file, several ranges, or something ServeContent will judge. It
// only bounds device reads; ServeContent still decides what is served.
func rangeEnd(h string, size int64) int64 {
	spec, ok := strings.CutPrefix(strings.TrimSpace(h), "bytes=")
	if !ok || strings.Contains(spec, ",") {
		return 0
	}
	first, last, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok {
		return 0
	}
	if first == "" {
		// A suffix: the tail, which ends where the file does.
		return size
	}
	if _, err := strconv.ParseInt(first, 10, 64); err != nil {
		return 0
	}
	if last == "" {
		return size
	}
	end, err := strconv.ParseInt(last, 10, 64)
	if err != nil || end < 0 {
		return 0
	}
	return min(end+1, size)
}
