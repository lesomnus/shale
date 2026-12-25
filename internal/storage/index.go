package storage

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
)

// Entry is one complete lamina file as the index knows it (§29).
type Entry struct {
	Key        string
	LaminaId   pdid.Id
	AttemptId  pdid.Id
	Size       int64
	Started    time.Time
	Ended      time.Time
	Expired    time.Time
	Deleted    time.Time
	Incomplete bool
	Committed  time.Time
	Record     *api.LaminaRecord
}

// Index is a sink's in-memory index of complete files, rebuilt from the
// xattrs at startup (§29).
type Index struct {
	mu      sync.RWMutex
	byKey   map[string]*Entry
	bytes   int64
	newest  time.Time
	scanned bool

	// pause, when a test sets it, is called where a request or the CP may
	// change a file under Scan.
	pause func(at scanStep, key string)
}

type scanStep int

const (
	scanBetweenReads scanStep = iota
	scanBeforeAdd
)

// NewIndex makes an empty index.
func NewIndex() *Index {
	return &Index{byKey: map[string]*Entry{}}
}

// Add puts or replaces an entry.
func (x *Index) Add(e *Entry) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if old, ok := x.byKey[e.Key]; ok {
		x.bytes -= old.Size
	}
	x.byKey[e.Key] = e
	x.bytes += e.Size
	if e.Committed.After(x.newest) {
		x.newest = e.Committed
	}
}

// Remove forgets a key.
func (x *Index) Remove(key string) *Entry {
	x.mu.Lock()
	defer x.mu.Unlock()
	e, ok := x.byKey[key]
	if !ok {
		return nil
	}
	delete(x.byKey, key)
	x.bytes -= e.Size

	return e
}

// addNew puts an entry unless the key has one, which is newer than what the
// scan read: a commit's, or one with dates set since.
func (x *Index) addNew(e *Entry) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, ok := x.byKey[e.Key]; ok {
		return false
	}
	x.byKey[e.Key] = e
	x.bytes += e.Size
	if e.Committed.After(x.newest) {
		x.newest = e.Committed
	}

	return true
}

// drop forgets the entry if it is still the key's.
func (x *Index) drop(e *Entry) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.byKey[e.Key] == e {
		delete(x.byKey, e.Key)
		x.bytes -= e.Size
	}
}

// with calls f with the key's entry, if it has one, which stays the key's
// until f returns. f must not use the index.
func (x *Index) with(key string, f func(e *Entry)) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if e, ok := x.byKey[key]; ok {
		f(e)
	}
}

// Get answers an entry.
func (x *Index) Get(key string) (*Entry, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	e, ok := x.byKey[key]

	return e, ok
}

// Len is how many laminae the index holds.
func (x *Index) Len() int {
	x.mu.RLock()
	defer x.mu.RUnlock()

	return len(x.byKey)
}

// Bytes is the sum of the sizes.
func (x *Index) Bytes() int64 {
	x.mu.RLock()
	defer x.mu.RUnlock()

	return x.bytes
}

// Newest is the latest commit time known.
func (x *Index) Newest() time.Time {
	x.mu.RLock()
	defer x.mu.RUnlock()

	return x.newest
}

// Scanned says whether the startup scan has finished.
func (x *Index) Scanned() bool {
	x.mu.RLock()
	defer x.mu.RUnlock()

	return x.scanned
}

// Snapshot copies every entry, for a walk that must not hold the lock.
func (x *Index) Snapshot() []*Entry {
	x.mu.RLock()
	defer x.mu.RUnlock()
	out := make([]*Entry, 0, len(x.byKey))
	for _, e := range x.byKey {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })

	return out
}

// EntryOf builds an entry from a record and the file's size.
func EntryOf(key string, r *api.LaminaRecord, size int64, committed time.Time) *Entry {
	e := &Entry{Key: key, Size: size, Record: r, Incomplete: r.GetIncomplete(), Committed: committed}
	e.LaminaId, _ = pdid.From(r.GetLaminaId())
	e.AttemptId, _ = pdid.From(r.GetAttemptId())
	if r.GetDateStartedMs() > 0 {
		e.Started = time.UnixMilli(r.GetDateStartedMs()).UTC()
	}
	if r.GetDateEndedMs() > 0 {
		e.Ended = time.UnixMilli(r.GetDateEndedMs()).UTC()
	}
	if r.GetDateExpiredMs() > 0 {
		e.Expired = time.UnixMilli(r.GetDateExpiredMs()).UTC()
	}
	if r.GetDateDeletedMs() > 0 {
		e.Deleted = time.UnixMilli(r.GetDateDeletedMs()).UTC()
	}

	return e
}

// ScanResult is what the startup scan found besides complete files.
type ScanResult struct {
	Complete int
	// Open and Damaged are what files looked like when the scan read them,
	// for adoptOpen and removeDamaged to judge again.
	Open    []OpenFile
	Damaged []string
	// Empty are files with neither a record nor a byte: what a crash leaves
	// between making a file and recording what it is.
	Empty   []string
	Unknown int
	// Errors are the files and directories that could not be read, the first
	// of them; Unread is how many there were.
	Errors []error
	Unread int
}

// OpenFile is an upload the scan found still open.
type OpenFile struct {
	Key      string
	Record   *api.LaminaRecord
	Size     int64
	Modified time.Time
}

// Scan walks the sink's laminae and rebuilds the index from their records
// (§29): inodes only, never data. Complete files whose size disagrees with
// the record are damaged (§12.3); open files are handed back for the abandon
// rule (§12.2).
//
// The node serves meanwhile, so a file may be written, committed, abandoned,
// deleted or given other dates between any two reads of it. The rule: what is
// read here without the key's upload only ever suspects. Whoever removes a
// file for it, or tracks one as open, enters the key's upload, takes its mu
// and reads the file again under it: no request writes then, and none can make
// the file anew. The index, which removes nothing, is not worth that lock: an entry is
// added only where a commit has not put a newer one, and then checked against
// the file, since whoever deletes a file or sets its dates changes the file
// first and the index next.
//
// The index is scanned once a scan saw every directory of a sink that was there
// throughout. One that was cancelled, or could not read a directory, answers an
// error and leaves it unscanned: files it did not see are not files the sink
// does not have. A file that cannot be read by itself is counted, and is no
// reason to do it all again.
func (x *Index) Scan(ctx context.Context, sink *Sink, progress func(n int), yield func() error) (ScanResult, error) {
	var res ScanResult
	root := filepath.Join(sink.Path, "laminae")
	n := 0
	seen := 0
	var unread error
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if p != root && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			// The rest is read all the same.
			res.failed(err)
			if unread == nil {
				unread = err
			}

			return nil
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		// A MAINT step every so many files: the walk is inode reads, and
		// the device's writes and reads get their turns between (§24).
		seen++
		if yield != nil && seen%256 == 0 {
			if err := yield(); err != nil {
				return err
			}
		}
		rel, err := filepath.Rel(sink.Path, p)
		if err != nil {
			return nil
		}
		key := filepath.ToSlash(rel)
		n++
		if progress != nil && n%1000 == 0 {
			progress(n)
		}
		x.scanFile(p, key, &res)

		return nil
	})

	if err == nil {
		err = unread
	}
	if err == nil {
		err = sink.Present()
	}
	if err != nil {
		return res, err
	}
	x.mu.Lock()
	x.scanned = true
	x.mu.Unlock()

	return res, nil
}

func (r *ScanResult) failed(err error) {
	r.Unread++
	if len(r.Errors) < 10 {
		r.Errors = append(r.Errors, err)
	}
}

// scanFile puts one file in the index, or among what the scan suspects.
func (x *Index) scanFile(path, key string, res *ScanResult) {
	for {
		r, size, modified, err := x.readFile(path, key)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			// Not ours, or unreadable: left alone (§23.1).
			res.Unknown++
			var no syscall.Errno
			if errors.As(err, &no) {
				res.failed(&fs.PathError{Op: "record", Path: path, Err: err})
			}
			if errors.Is(err, ErrNoRecord) {
				if st, err := os.Lstat(path); err == nil && st.Size() == 0 {
					res.Empty = append(res.Empty, key)
				}
			}
			return
		}
		switch r.GetState() {
		case api.RecordState_RECORD_STATE_COMPLETE:
		case api.RecordState_RECORD_STATE_OPEN:
			res.Open = append(res.Open, OpenFile{Key: key, Record: r, Size: size, Modified: modified})
			return
		default:
			res.Unknown++
			return
		}
		if r.GetSize() != size {
			res.Damaged = append(res.Damaged, key)
			return
		}
		x.paused(scanBeforeAdd, key)
		e := EntryOf(key, r, size, modified)
		if !x.addNew(e) {
			res.Complete++
			return
		}
		// A deletion or other dates since the read did not find the entry:
		// it is taken back, and the file read again.
		if now, err := ReadRecordPath(path); err == nil && proto.Equal(now, r) {
			res.Complete++
			return
		}
		x.drop(e)
	}
}

// readFile reads a file's record and then its size. In this order a commit in
// between, which writes the record last, is seen as an open file, and not as a
// complete one of another size.
func (x *Index) readFile(path, key string) (*api.LaminaRecord, int64, time.Time, error) {
	r, err := ReadRecordPath(path)
	if err != nil {
		return nil, 0, time.Time{}, err
	}
	x.paused(scanBetweenReads, key)
	st, err := os.Lstat(path)
	if err != nil {
		return nil, 0, time.Time{}, err
	}

	return r, st.Size(), st.ModTime(), nil
}

func (x *Index) paused(at scanStep, key string) {
	if x.pause != nil {
		x.pause(at, key)
	}
}
