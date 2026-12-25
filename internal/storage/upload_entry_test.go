package storage

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/token"
)

// How long a test waits for what must happen, on however slow a machine.
const patience = 20 * time.Second

// openPut is a PUT whose body the test drives, in a goroutine of its own.
type openPut struct {
	*deadlineRecorder
	done chan struct{}
}

func (tn timedNode) open(key, tok string, body readerFunc) openPut {
	p := openPut{
		deadlineRecorder: &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), past: make(chan struct{})},
		done:             make(chan struct{}),
	}
	req := httptest.NewRequest(http.MethodPut, "http://node/"+key, body)
	req.Header.Set("Authorization", token.Scheme+" "+tok)
	req.Header.Set(HdrUploadOffset, "0")
	req.Header.Set(HdrUploadComplete, "?1")
	go func() {
		defer close(p.done)
		tn.n.dp.ServeHTTP(p, req)
	}()

	return p
}

func wait(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(patience):
		t.Fatal("timed out: " + what)
	}
}

func (tn timedNode) entry(key string) *upload {
	d := tn.n.dp
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.uploads[d.uploadKey(tn.n.sinks[0], key)]
}

func (tn timedNode) entries() int {
	d := tn.n.dp
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.uploads)
}

func buffered(c *api.TokenClaims) {
	c.SetMode(api.UploadMode_UPLOAD_MODE_BUFFERED)
	c.SetMaxLength(1000)
}

// Each way a buffered upload is abandoned, with a request already waiting for
// its key: the waiting one starts the upload over, and has the key to itself
// as any writer has. waiter is the body of that request.
var abandonUnderWaiter = map[string]func(t *testing.T, tn timedNode, key, tok string, waiter readerFunc) openPut{
	"413": func(t *testing.T, tn timedNode, key, tok string, waiter readerFunc) openPut {
		next := make(chan openPut, 1)
		var first openPut
		ready := make(chan struct{})
		first = tn.open(key, tok, func(p []byte) (int, error) {
			<-ready
			next <- tn.open(key, tok, waiter)
			// Superseded: the next request has registered on the key. This
			// read brings too much all the same.
			select {
			case <-first.past:
			case <-time.After(patience):
				t.Error("the next request did not take the key")
			}

			return copy(p, make([]byte, 2000)), nil
		})
		close(ready)
		wait(t, first.done, "the upload past its max_length")
		require.Equal(t, http.StatusRequestEntityTooLarge, first.Code)

		return <-next
	},
	"abandon_timeout": func(t *testing.T, tn timedNode, key, tok string, waiter readerFunc) openPut {
		w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 100))
		require.Equal(t, http.StatusNoContent, w.Code)
		// In the sweep's place: it holds mu when the request arrives.
		d := tn.n.dp
		u := tn.entry(key)
		require.NotNil(t, u)
		u.mu.Lock()
		next := tn.open(key, tok, waiter)
		require.Eventually(t, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()

			return u.newest != nil
		}, patience, time.Millisecond)
		d.abandon(u, nil, 0, "abandon_timeout")
		u.mu.Unlock()

		return next
	},
}

// An upload abandoned under a waiting request does not let two writers reach
// the key's file: a third request ends the one that waited before it writes.
func TestPutAbandonedUnderWaiterKeepsOneWriter(t *testing.T) {
	for name, abandon := range abandonUnderWaiter {
		t.Run(name, func(t *testing.T) {
			tn := newTimedNode(t)
			key := "laminae/entry/one-writer"
			tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered)

			reading, release := make(chan struct{}), make(chan struct{})
			var writing atomic.Bool
			var second openPut
			ready := make(chan struct{})
			second = abandon(t, tn, key, tok, func(p []byte) (int, error) {
				writing.Store(true)
				defer writing.Store(false)
				close(reading)
				<-ready
				select {
				case <-second.past:
				case <-release:
				}

				return 0, os.ErrDeadlineExceeded
			})
			close(ready)
			wait(t, reading, "the waiting request gets the key")

			sent := false
			third := tn.open(key, tok, func(p []byte) (int, error) {
				if writing.Load() {
					t.Error("two requests write one file")
				}
				if sent {
					return 0, io.EOF
				}
				sent = true

				return copy(p, "third"), nil
			})
			wait(t, third.done, "the third request")
			close(release)
			wait(t, second.done, "the second request")
			require.Equal(t, http.StatusCreated, third.Code, third.Body.String())
			require.Equal(t, http.StatusServiceUnavailable, second.Code)
			require.Zero(t, tn.entries())
		})
	}
}

// The upload such a request leaves open is swept like any other.
func TestPutAbandonedUnderWaiterIsSwept(t *testing.T) {
	for name, abandon := range abandonUnderWaiter {
		t.Run(name, func(t *testing.T) {
			tn := newTimedNode(t)
			key := "laminae/entry/swept"
			tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered)
			second := abandon(t, tn, key, tok, func(p []byte) (int, error) {
				return 0, io.ErrUnexpectedEOF
			})
			wait(t, second.done, "the second request")
			require.Equal(t, http.StatusServiceUnavailable, second.Code)
			path, err := tn.n.sinks[0].FilePath(key)
			require.NoError(t, err)
			require.FileExists(t, path)

			u := tn.entry(key)
			require.NotNil(t, u, "the open file has no entry: nothing will sweep it")
			u.mu.Lock()
			u.last = time.Now().Add(-time.Hour)
			u.mu.Unlock()
			tn.n.dp.sweepAbandoned(t.Context())
			require.NoFileExists(t, path)
			require.Zero(t, tn.entries())
			require.Zero(t, tn.n.sinks[0].reserved)
		})
	}
}

// The node serves while the startup scan runs (§29): a file the scan saw open
// may have a writer by the time it is adopted, which keeps the key.
func TestAdoptOpenKeepsTheWriter(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/entry/adopt"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
	reading, release := make(chan struct{}), make(chan struct{})
	var first openPut
	ready := make(chan struct{})
	first = tn.open(key, tok, func(p []byte) (int, error) {
		close(reading)
		<-ready
		select {
		case <-first.past:
		case <-release:
		}

		return 0, os.ErrDeadlineExceeded
	})
	close(ready)
	wait(t, reading, "the writer reads")
	defer close(release)

	s := tn.n.sinks[0]
	res, err := s.Index.Scan(t.Context(), s, nil, nil)
	require.NoError(t, err)
	require.Len(t, res.Open, 1)
	tn.n.dp.adoptOpen(s, res.Open)

	newer := tn.open(key, tok, bytes.NewReader(nil).Read)
	wait(t, first.past, "the newer request ends the writer")
	wait(t, newer.done, "the newer request")
	require.Equal(t, http.StatusCreated, newer.Code)
}

// A file the scan saw open and a request completed since is not an upload:
// the abandon rule would delete the lamina.
func TestAdoptOpenSkipsACompletedFile(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/entry/adopt-complete"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered)
	w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 100))
	require.Equal(t, http.StatusNoContent, w.Code)
	s := tn.n.sinks[0]
	res, err := s.Index.Scan(t.Context(), s, nil, nil)
	require.NoError(t, err)
	require.Len(t, res.Open, 1)
	res.Open[0].Modified = time.Now().Add(-time.Hour)

	w = tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0"}, make([]byte, 100))
	require.Equal(t, http.StatusCreated, w.Code)
	tn.n.dp.adoptOpen(s, res.Open)
	tn.n.dp.sweepAbandoned(t.Context())
	path, err := s.FilePath(key)
	require.NoError(t, err)
	require.FileExists(t, path)
	require.Zero(t, tn.entries())
}

// The scan's open files are swept once idle, and what they reserve is
// released with them.
func TestAdoptOpenIsSwept(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/entry/adopt-sweep"
	s := tn.n.sinks[0]
	path, err := s.FilePath(key)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path[:strings.LastIndex(path, "/")], 0o755))
	require.NoError(t, os.WriteFile(path, make([]byte, 100), 0o644))
	require.NoError(t, WriteRecordPath(path, api.LaminaRecord_builder{
		FormatVersion: FormatVersion, State: api.RecordState_RECORD_STATE_OPEN,
		Mode: api.UploadMode_UPLOAD_MODE_BUFFERED, SizeHint: 1000, AbandonTimeoutSeconds: 10,
	}.Build()))
	res, err := s.Index.Scan(t.Context(), s, nil, nil)
	require.NoError(t, err)
	require.Len(t, res.Open, 1)

	tn.n.dp.adoptOpen(s, res.Open)
	tn.n.dp.sweepAbandoned(t.Context())
	require.FileExists(t, path, "it is not idle for its abandon_timeout yet")
	require.EqualValues(t, 1000, s.reserved)

	u := tn.entry(key)
	u.mu.Lock()
	u.last = time.Now().Add(-time.Hour)
	u.mu.Unlock()
	tn.n.dp.sweepAbandoned(t.Context())
	require.NoFileExists(t, path)
	require.Zero(t, s.reserved)
	require.Zero(t, tn.entries())
}

// A request that leaves no open file leaves no entry either.
func TestPutLeavesNoEntryWithoutAnUpload(t *testing.T) {
	const n = 50
	for name, c := range map[string]struct {
		offset string
		code   int
		before func(t *testing.T, tn timedNode, key, tok string)
	}{
		"complete already": {"0", http.StatusOK, func(t *testing.T, tn timedNode, key, tok string) {
			w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0"}, []byte("body"))
			require.Equal(t, http.StatusCreated, w.Code)
		}},
		"no upload to resume": {"4096", http.StatusConflict, nil},
		"no writes": {"0", http.StatusServiceUnavailable, func(t *testing.T, tn timedNode, key, tok string) {
			tn.n.sinks[0].SetAccept(false)
		}},
		"upload limit": {"0", http.StatusServiceUnavailable, func(t *testing.T, tn timedNode, key, tok string) {
			tn.n.dp.limits.MaxUploads = 0
		}},
	} {
		t.Run(name, func(t *testing.T) {
			tn := newTimedNode(t)
			for i := range n {
				key := fmt.Sprintf("laminae/entry/leak/%d", i)
				tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
				if c.before != nil {
					c.before(t, tn, key, tok)
				}
				w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: c.offset}, []byte("body"))
				require.Equal(t, c.code, w.Code, w.Body.String())
			}
			tn.n.dp.sweepAbandoned(t.Context())
			require.Zero(t, tn.entries(), "of %d requests", n)
		})
	}
}

// A request superseded while it waits for the key is answered then, with the
// offset on the device, not once the ones before and after it are done.
func TestPutSupersededWaiterIsAnsweredAtOnce(t *testing.T) {
	tn := newTimedNode(t)
	tn.n.dp.limits.PartSize = 2 * Align
	key := "laminae/entry/waiter"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)

	// A writer that is slow to end: its read does not heed the deadline.
	stuck, release := make(chan struct{}), make(chan struct{})
	left := 2 * Align
	first := tn.open(key, tok, func(p []byte) (int, error) {
		if left == 0 {
			close(stuck)
			<-release
			return 0, os.ErrDeadlineExceeded
		}
		n := min(left, len(p))
		left -= n

		return n, nil
	})
	wait(t, stuck, "the writer has a part on the device")

	second := tn.open(key, tok, func(p []byte) (int, error) {
		t.Error("a request read its body without the key")
		return 0, io.EOF
	})
	wait(t, first.past, "the second request waits for the key")
	third := tn.open(key, tok, bytes.NewReader(nil).Read)
	wait(t, second.past, "the third request takes the key")

	select {
	case <-second.done:
		require.Equal(t, http.StatusServiceUnavailable, second.Code)
		require.Equal(t, fmt.Sprint(2*Align), second.Header().Get(HdrUploadOffset))
		require.Equal(t, "?0", second.Header().Get(HdrUploadComplete))
		require.Equal(t, "1", second.Header().Get(HdrRetryAfter))
	case <-time.After(patience):
		t.Error("the superseded request still waits for the writer")
	}
	select {
	case <-third.done:
		t.Error("the newest request did not wait for the writer")
	default:
	}
	close(release)
	wait(t, first.done, "the writer")
	wait(t, second.done, "the second request")
	wait(t, third.done, "the newest request")
	// Its offset is not the node's: it is told where to go on from.
	require.Equal(t, http.StatusConflict, third.Code)
	require.Equal(t, fmt.Sprint(2*Align), third.Header().Get(HdrUploadOffset))
}
