package storage

import (
	"bytes"
	"crypto/rand"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lesomnus/shale/api"
)

// What a 2xx says of the device (§12.4), when an fsync fails and when the node
// is killed at any point of an upload.

var whole = map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}

func at(offset int) map[string]string {
	return map[string]string{HdrUploadOffset: strconv.Itoa(offset), HdrUploadComplete: "?1"}
}

func live(c *api.TokenClaims) { c.SetMode(api.UploadMode_UPLOAD_MODE_LIVE) }

// sweepNow is the abandon sweep long after the last byte.
func (tn timedNode) sweepNow(t *testing.T, key string) {
	t.Helper()
	if u := tn.entry(key); u != nil {
		u.last = time.Now().Add(-time.Hour)
	}
	tn.n.dp.sweepAbandoned(t.Context())
}

// again is the node after a restart: the same identity on the same sink, with
// nothing in RAM.
func (tn timedNode) again(t *testing.T) timedNode {
	t.Helper()
	old := tn.n.sinks[0]
	n, err := New(tn.n.cfg)
	require.NoError(t, err)
	s, err := OpenSink(SinkConfig{Path: old.Path, Capacity: old.Capacity, Device: old.DeviceId}, old.Marks)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	require.Equal(t, old.Id, s.Id)
	n.sinks, n.byId[s.Id], n.id, n.m, n.verifier = []*Sink{s}, s, tn.n.id, tn.n.m, tn.n.verifier

	return timedNode{n: n, reader: tn.reader, ctx: tn.ctx, sign: tn.sign}
}

// killedAt is a node killed at that point of the upload, started again.
func (tn timedNode) killedAt(t *testing.T, step commitStep, key, tok string, body []byte) timedNode {
	t.Helper()
	type killed struct{}
	tn.n.dp.pause = func(at commitStep, k string) {
		if at == step && k == key {
			panic(killed{})
		}
	}
	func() {
		defer func() { require.Equal(t, killed{}, recover(), "the upload got to where the node is killed") }()
		tn.do(http.MethodPut, "/"+key, tok, whole, body)
	}()

	return tn.again(t)
}

// An upload whose fsync failed is not stored, whoever asks and however often:
// the record says complete only once the bytes are durable, and what the device
// did not keep is not completed by a retry whose fsync finds nothing to do.
func TestFsyncFailureIsNotACommit(t *testing.T) {
	for name, from := range map[string]commitStep{"of the bytes": stepWritten, "of the record": stepRecorded} {
		t.Run(name, func(t *testing.T) {
			if !inChild(t) {
				return
			}
			tn := newTimedNode(t)
			key := "laminae/durable/fsync"
			tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered, func(c *api.TokenClaims) { c.SetMaxLength(1 << 20) })
			tn.n.dp.pause = func(at commitStep, _ string) {
				if at == from {
					failSyscall(t, unix.SYS_FSYNC, syscall.EIO)
				}
			}
			body := make([]byte, 10000)
			for range 3 {
				w := tn.do(http.MethodPut, "/"+key, tok, whole, body)
				require.Equal(t, StatusElsewhere, w.Code, w.Body.String())
				require.NotEqual(t, "?1", w.Header().Get(HdrUploadComplete))
				w = tn.do(http.MethodHead, "/"+key, tok, nil, nil)
				require.NotEqual(t, "?1", w.Header().Get(HdrUploadComplete), "HEAD is as good as a 201 to a producer")
			}
			// Nor after a restart.
			w := tn.again(t).do(http.MethodPut, "/"+key, tok, at(len(body)), nil)
			require.GreaterOrEqual(t, w.Code, 400, "the mark is in the file")

			_, indexed := tn.n.sinks[0].Index.Get(key)
			require.False(t, indexed)
			require.Empty(t, tn.events(key))
			tn.sweepNow(t, key)
			require.NoFileExists(t, filepath.Join(tn.n.sinks[0].Path, key))
			require.Equal(t, []string{"missing " + api.MissingReason_MISSING_REASON_ABANDONED.String()}, tn.events(key))
		})
	}
}

// A live upload the device may not have kept ends as an incomplete lamina, with
// what there is of it, and never as a complete one.
func TestSpoiledLiveUploadIsIncompleteAtMost(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/durable/spoiled"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, live)
	w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 8192))
	require.Equal(t, http.StatusNoContent, w.Code)
	u := tn.entry(key)
	path, _ := s.FilePath(key)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	tn.n.dp.spoil(u, f)
	require.NoError(t, f.Close())

	w = tn.do(http.MethodPut, "/"+key, tok, at(8192), nil)
	require.Equal(t, StatusElsewhere, w.Code)
	tn.sweepNow(t, key)
	e, ok := s.Index.Get(key)
	require.True(t, ok)
	require.True(t, e.Incomplete)
	require.EqualValues(t, 8192, e.Size)
	w = tn.do(http.MethodPut, "/"+key, tok, at(8192), nil)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "?1", w.Header().Get(HdrIncomplete))
}

// A node killed at any point of a commit, and started again: the producer that
// asks again gets its lamina stored, to the byte.
func TestKilledWhileStoring(t *testing.T) {
	body := make([]byte, 10000) // Not a multiple of a block.
	rand.Read(body)
	for name, c := range map[string]struct {
		step   commitStep
		offset int // where the retry finds the upload
		code   int
	}{
		"before the record":              {stepCreated, 0, http.StatusCreated},
		"after the last byte":            {stepWritten, len(body), http.StatusCreated},
		"before it says complete":        {stepSynced, len(body), http.StatusCreated},
		"before what it says is durable": {stepRecorded, -1, http.StatusOK},
	} {
		for _, scanned := range []bool{false, true} {
			t.Run(name+map[bool]string{true: ", scanned"}[scanned], func(t *testing.T) {
				tn := newTimedNode(t)
				key := "laminae/durable/2026/killed"
				tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, live)
				tn = tn.killedAt(t, c.step, key, tok, body)
				path := filepath.Join(tn.n.sinks[0].Path, key)
				if scanned {
					tn.n.scan(t.Context(), tn.n.sinks[0])
					if c.step == stepCreated {
						require.NoFileExists(t, path, "the scan leaves no file nobody has")
						require.Zero(t, tn.entries())
					}
				}

				w := tn.do(http.MethodHead, "/"+key, tok, nil, nil)
				switch c.offset {
				case 0:
					require.Equal(t, http.StatusNotFound, w.Code)
				case -1:
					require.Equal(t, "?1", w.Header().Get(HdrUploadComplete))
				default:
					require.Equal(t, "?0", w.Header().Get(HdrUploadComplete))
					require.Equal(t, strconv.Itoa(c.offset), w.Header().Get(HdrUploadOffset), "no byte that is not the producer's")
				}
				from := max(0, c.offset)
				w = tn.do(http.MethodPut, "/"+key, tok, at(from), body[from:])
				require.Equal(t, c.code, w.Code, w.Body.String())
				require.Equal(t, "?1", w.Header().Get(HdrUploadComplete))
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				require.True(t, bytes.Equal(body, got))
				_, indexed := tn.n.sinks[0].Index.Get(key)
				require.True(t, indexed)
				require.Contains(t, tn.events(key), "stored", "the CP hears of what the producer was told")
				require.Zero(t, tn.entries())
			})
		}
	}
}

// The producer does not come back: what the abandon rule makes of the file is
// what the producer sent, with nothing after it.
func TestKilledWhileStoringAndAbandoned(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/durable/abandoned"
	body := bytes.Repeat([]byte{0xff}, 10000)
	tn = tn.killedAt(t, stepWritten, key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT, live), body)
	tn.n.scan(t.Context(), tn.n.sinks[0])
	tn.sweepNow(t, key)
	e, ok := tn.n.sinks[0].Index.Get(key)
	require.True(t, ok)
	require.True(t, e.Incomplete)
	got, err := os.ReadFile(filepath.Join(tn.n.sinks[0].Path, key))
	require.NoError(t, err)
	require.True(t, bytes.Equal(body, got), "%d bytes", len(got))
}

// A file whose record says complete, left by a node that was killed before that
// was durable: nobody is told it is stored while the device does not take it.
func TestKilledWhileStoringThenFsyncFails(t *testing.T) {
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	key := "laminae/durable/recorded"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered, func(c *api.TokenClaims) { c.SetMaxLength(1 << 20) })
	tn = tn.killedAt(t, stepRecorded, key, tok, make([]byte, 10000))
	failSyscall(t, unix.SYS_FSYNC, syscall.EIO)
	w := tn.do(http.MethodPut, "/"+key, tok, whole, make([]byte, 10000))
	require.Equal(t, StatusElsewhere, w.Code)
	w = tn.do(http.MethodHead, "/"+key, tok, nil, nil)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.NotEqual(t, "?1", w.Header().Get(HdrUploadComplete))
	require.Zero(t, tn.n.sinks[0].Index.Len())

	failSyscall(t, unix.SYS_SYNCFS, syscall.EIO)
	require.Error(t, tn.n.scanOnce(t.Context(), tn.n.sinks[0]))
	require.Zero(t, tn.n.sinks[0].Index.Len(), "nor does the scan say so")
	require.False(t, tn.n.sinks[0].Index.Scanned())
}
