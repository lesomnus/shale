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
// mu is the writer's: a request holds it for as long as it is open, and it
// guards every field but newest, which a request that does not hold it yet
// needs, and dataStartedMs. Whoever gets mu knows no request is writing.
type upload struct {
	mu      sync.Mutex
	key     string
	sink    *Sink
	actor   pdid.Id
	claims  *api.TokenClaims
	record  *api.LaminaRecord
	last    time.Time
	hint    int64
	started *time.Time
	// newest is the latest request to arrive that is still open, writing or
	// waiting for mu, for the next one to supersede (§12.2: one writer per
	// key); guarded by DataPlane.mu.
	newest *putRequest
	// crc is the CRC32C of the bytes up to crcAt, when the record asks for
	// one (§30); crcAt of -1 means it has to be recomputed from the file.
	crc   uint32
	crcAt int64

	// dataStartedMs is the heartbeat snapshot. An upload holds mu throughout
	// live I/O, so metrics must neither read record unsafely nor wait for mu.
	dataStartedMs atomic.Int64
}

// errSuperseded ends a request whose key a newer one took (§12.2).
var errSuperseded = errors.New("a newer request took the key")

// putRequest is one open PUT, as the request that supersedes it sees it.
type putRequest struct {
	rc *http.ResponseController

	// mu makes supersede and arm exclusive, so that arming the idle timeout
	// never undoes the deadline that ended the request.
	mu         sync.Mutex
	superseded bool
}

// supersede ends the request: the read it is in, or else its next one.
func (q *putRequest) supersede() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.superseded = true
	q.rc.SetReadDeadline(time.Now())
}

// arm gives the next read of the body its idle timeout, unless the request
// is superseded.
func (q *putRequest) arm(idle time.Duration) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.superseded {
		return errSuperseded
	}
	q.rc.SetReadDeadline(time.Now().Add(idle))

	return nil
}

// setRecord is called under mu, or before publishing a newly adopted upload.
func (u *upload) setRecord(record *api.LaminaRecord) {
	u.record = record
	u.dataStartedMs.Store(record.GetDateStartedMs())
}

// DataPlane serves the lamina paths of every sink on this node.
type DataPlane struct {
	node   *Node
	limits Limits
	log    *slog.Logger
	pool   *pool

	mu       sync.Mutex
	uploads  map[string]*upload // by sink+key
	perActor map[pdid.Id]int
	readers  map[pdid.Id]int
	nReaders int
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
	if err := token.Check(c, d.node.id.Bytes(), ops...); err != nil {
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
	req := &putRequest{rc: http.NewResponseController(w)}
	uk := d.uploadKey(sink, key)
	d.mu.Lock()
	u, ok := d.uploads[uk]
	if !ok {
		u = &upload{key: key, sink: sink, actor: actor, claims: c}
		d.uploads[uk] = u
	}
	if u.newest != nil {
		u.newest.supersede()
	}
	u.newest = req
	d.mu.Unlock()
	defer func() {
		// Once this returns the connection may carry another request, which
		// a late supersede would end instead.
		d.mu.Lock()
		if u.newest == req {
			u.newest = nil
		}
		d.mu.Unlock()
	}()

	u.mu.Lock()
	defer u.mu.Unlock()
	u.last = time.Now()
	defer func() { u.last = time.Now() }()

	// What is on disk already.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	var cur int64
	var rec *api.LaminaRecord
	switch {
	case err == nil:
		rec, err = ReadRecord(f)
		if err != nil {
			f.Close()
			http.Error(w, "the file has no record", http.StatusConflict)
			return
		}
		if rec.GetState() == api.RecordState_RECORD_STATE_COMPLETE {
			f.Close()
			// Already complete: the producer may have missed the 201 (§12.5).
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
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		cur = st.Size()
		if offset > 0 {
			d.node.m.resumes.Add(r.Context(), 1, sinkAttr(sink))
		}
		if length >= 0 && rec.GetSizeHint() > 0 && r.Header.Get(HdrUploadLength) != "" && rec.GetSizeHint() != length && rec.GetMode() == api.UploadMode_UPLOAD_MODE_BUFFERED {
			f.Close()
			http.Error(w, "a different Upload-Length for the same key", http.StatusConflict)
			return
		}
	case errors.Is(err, os.ErrNotExist):
		if offset != 0 {
			w.Header().Set(HdrUploadOffset, "0")
			http.Error(w, "no upload at this key yet", http.StatusConflict)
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
			w.Header().Set(HdrRetryAfter, "10")
			d.node.m.refused.Add(r.Context(), 1, reasonAttr("upload_limit"))
			d.log.Info("refused: at the upload limit", "sink", sink.Id.String(), "key", key, "uploads", sink.uploads.Load(), "actor", actor.String())
			http.Error(w, "at the upload limit", http.StatusServiceUnavailable)
			return
		}
		defer d.release(sink, actor)

		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		rec = RecordFromToken(c, hint)
		if started != nil {
			rec.SetDateStartedMs(started.UnixMilli())
		}
		if err := WriteRecord(f, rec); err != nil {
			f.Close()
			os.Remove(path)
			http.Error(w, "cannot write the record: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if sink.Caps.GetFallocate() && hint > 0 {
			reserve(f, hint)
		}
		sink.Reserve(hint)
		u.hint = hint
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	u.setRecord(rec)

	if offset != cur {
		w.Header().Set(HdrUploadOffset, strconv.FormatInt(cur, 10))
		setBool(w.Header(), HdrUploadComplete, false)
		http.Error(w, "offset mismatch", http.StatusConflict)
		return
	}

	// The running checksum (§30): a node that restarts, or dropped a tail,
	// recomputes it from the file, as MAINT work, before it continues.
	wantCrc := rec.GetCrc32C()
	if wantCrc && u.crcAt != cur {
		crc, err := d.recomputeCrc(r.Context(), sink, f, cur)
		if err != nil {
			http.Error(w, "checksum: "+err.Error(), http.StatusInternalServerError)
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
	df, err := openData(path, sink.Caps.GetOdirect() && !d.limits.Buffered)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer df.Close()
	pt := newPart(d.pool, d.limits.PartSize)
	defer pt.free()
	written := cur  // on the device
	received := cur // including what the part holds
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
			if err != nil {
				readErr = err
				break
			}
			written += int64(n)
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
		if n, err := pt.flushAll(df, written); err == nil {
			written += int64(n)
		}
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
		if n, err := pt.flush(df, written); err == nil {
			written += int64(n)
		}
		u.crcAt = -1
		d.log.Debug("upload interrupted", "key", key, "offset", written, "err", readErr.Error())
		w.Header().Set(HdrUploadOffset, strconv.FormatInt(written, 10))
		setBool(w.Header(), HdrUploadComplete, false)
		w.Header().Set(HdrRetryAfter, "1")
		http.Error(w, "the upload was interrupted: "+readErr.Error(), http.StatusServiceUnavailable)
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
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		written += int64(n)
		if written != received {
			u.crcAt = -1
		}
		w.Header().Set(HdrUploadOffset, strconv.FormatInt(written, 10))
		setBool(w.Header(), HdrUploadComplete, false)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// The last part, padded to alignment, and the commit with its fsync:
	// one WRITE job; commit truncates to the size.
	var n int
	err = d.node.onDevice(r.Context(), sink, ClassWrite, int64(pt.n), func() error {
		var err error
		n, err = pt.flushAll(df, written)

		return err
	})
	if err != nil {
		// The device would not take it (the node is stopping): what is
		// held reaches the device as on a disconnect, and the upload stays
		// open for the producer to finish elsewhere or later.
		if k, ferr := pt.flush(df, written); ferr == nil {
			written += int64(k)
		}
		u.crcAt = -1
		d.log.Info("refused: the device would not take the last part", "sink", sink.Id.String(), "key", key, "err", err.Error())
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	written += int64(n)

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
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set(HdrUploadOffset, strconv.FormatInt(written, 10))
	setBool(w.Header(), HdrUploadComplete, true)
	w.WriteHeader(http.StatusCreated)
}

// commit finalizes an open file: the record says complete with the final
// size, one fsync, the index, the event (§12.1 steps 8-10).
func (d *DataPlane) commit(u *upload, f *os.File, size int64, ended *time.Time, incomplete bool) error {
	sink := u.sink
	rec := u.record
	d.node.m.committed.Add(context.Background(), 1, metric.WithAttributes(attribute.String("sink", sink.Id.String()), attribute.Bool("incomplete", incomplete)))
	d.node.m.bytes.Add(context.Background(), size, sinkAttr(sink))
	d.node.committedBytes.Add(size)
	if err := f.Truncate(size); err != nil {
		return err
	}
	if sink.Caps.GetFallocate() && u.hint > size {
		unreserve(f, size, u.hint)
	}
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
	if err := f.Sync(); err != nil {
		return err
	}
	sink.Reserve(-u.hint)
	u.hint = 0

	e := EntryOf(u.key, rec, size, now)
	sink.Index.Add(e)

	d.mu.Lock()
	delete(d.uploads, d.uploadKey(sink, u.key))
	d.mu.Unlock()

	d.node.outbox.Push(api.Event_builder{Stored: storedEvent(sink, e, now)}.Build())

	return nil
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
	if u.record.GetMode() == api.UploadMode_UPLOAD_MODE_BUFFERED || size == 0 {
		path, _ := sink.FilePath(u.key)
		if f != nil {
			f.Close()
		}
		os.Remove(path)
		sink.Reserve(-u.hint)
		d.mu.Lock()
		delete(d.uploads, d.uploadKey(sink, u.key))
		d.mu.Unlock()
		d.node.outbox.Push(api.Event_builder{Missing: api.LaminaMissing_builder{
			SinkId:       sink.Id.Bytes(),
			LaminaKey:    u.key,
			LaminaId:     u.record.GetLaminaId(),
			AttemptId:    u.record.GetAttemptId(),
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
			return
		}
		own = true
	}
	if own {
		defer f.Close()
	}
	if err := d.commit(u, f, size, nil, true); err != nil {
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
	st, err := os.Stat(path)
	if err != nil {
		w.Header().Set(HdrUploadOffset, "0")
		setBool(w.Header(), HdrUploadComplete, false)
		if c.GetOp() == api.TokenOp_TOKEN_OP_GET {
			d.missing(sink, key, c)
		}
		w.WriteHeader(http.StatusNotFound)
		return
	}
	rec, err := ReadRecordPath(path)
	if err != nil {
		http.Error(w, "the file has no record", http.StatusConflict)
		return
	}
	complete := rec.GetState() == api.RecordState_RECORD_STATE_COMPLETE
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
		st, err := os.Stat(path)
		if err != nil {
			d.missing(sink, key, c)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		rec, err := ReadRecordPath(path)
		if err != nil || rec.GetState() != api.RecordState_RECORD_STATE_COMPLETE {
			http.Error(w, "not complete", http.StatusNotFound)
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
		d.missing(sink, key, c)
		http.Error(w, "not found", http.StatusNotFound)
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
		us = append(us, u)
	}
	d.mu.Unlock()

	now := time.Now()
	for _, u := range us {
		if !u.mu.TryLock() {
			continue
		}
		if u.record == nil {
			u.mu.Unlock()
			continue
		}
		timeout := time.Duration(u.record.GetAbandonTimeoutSeconds()) * time.Second
		if timeout <= 0 {
			timeout = 5 * time.Minute
		}
		if now.Sub(u.last) < timeout {
			u.mu.Unlock()
			continue
		}
		path, _ := u.sink.FilePath(u.key)
		st, err := os.Stat(path)
		if err != nil {
			d.mu.Lock()
			delete(d.uploads, d.uploadKey(u.sink, u.key))
			d.mu.Unlock()
			u.mu.Unlock()
			continue
		}
		d.abandon(u, nil, st.Size(), "abandon_timeout")
		u.mu.Unlock()
	}
}

// adoptOpen applies the abandon rule to open files the startup scan found
// (§12.2): they are left alone until idle for their abandon_timeout.
func (d *DataPlane) adoptOpen(sink *Sink, open []OpenFile) {
	for _, o := range open {
		u := &upload{key: o.Key, sink: sink, last: o.Modified, hint: o.Record.GetSizeHint()}
		u.setRecord(o.Record)
		if id, err := pdid.From(o.Record.GetAttemptId()); err == nil {
			_ = id
		}
		sink.Reserve(u.hint)
		d.mu.Lock()
		d.uploads[d.uploadKey(sink, o.Key)] = u
		d.mu.Unlock()
	}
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
