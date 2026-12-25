package storage

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lesomnus/shale/api"
)

// A device that fails a write is said to have failed: the producer is sent
// elsewhere at once (§13), the heartbeat counts it, and the device takes no new
// upload until the CP has answered (§27).
func TestWriteErrorIsReported(t *testing.T) {
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	// Another sink on the same disk.
	o, err := OpenSink(SinkConfig{Path: filepath.Join(t.TempDir(), "other"), Capacity: 1 << 30, Device: s.DeviceId}, DefaultWatermarks)
	require.NoError(t, err)
	tn.n.sinks = append(tn.n.sinks, o)
	key := "laminae/faults/eio"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, func(c *api.TokenClaims) { c.SetMaxLength(64 << 20) })
	failSyscall(t, unix.SYS_PWRITE64, syscall.EIO)

	w := tn.do(http.MethodPut, "/"+key, tok, whole, make([]byte, 20<<20))
	require.Equal(t, StatusElsewhere, w.Code, w.Body.String())
	require.Empty(t, w.Header().Get(HdrRetryAfter))
	r := tn.n.deviceReports()
	require.Len(t, r, 1)
	require.EqualValues(t, 1, r[0].GetIoErrors())
	require.EqualValues(t, 1, r[0].GetFailedWrites())
	_, sums := tn.collect(t)
	require.EqualValues(t, 1, sums["shale.node.io_errors"])

	require.False(t, s.AcceptsWrites())
	require.False(t, o.AcceptsWrites(), "every sink on the device")
	other := "laminae/faults/next"
	w = tn.do(http.MethodPut, "/"+other, tn.sign(other, api.TokenOp_TOKEN_OP_PUT), whole, nil)
	require.Equal(t, StatusElsewhere, w.Code, "refused before anything is made")
	require.NoFileExists(t, filepath.Join(s.Path, other))
	s.excluded.Store(time.Now().Add(-localExclusion).UnixNano())
	require.True(t, s.AcceptsWrites(), "a CP that does not answer does not stop the recording")
}

// No room is no failure of the device, and the producer goes elsewhere at once.
func TestNoSpaceGoesElsewhere(t *testing.T) {
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	key := "laminae/faults/enospc"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
	failSyscall(t, unix.SYS_PWRITE64, syscall.ENOSPC)
	for _, size := range []int{100, 4096, 10000} {
		w := tn.do(http.MethodPut, "/"+key, tok, whole, make([]byte, size))
		require.Equal(t, StatusElsewhere, w.Code, w.Body.String())
	}
	require.Zero(t, tn.n.deviceReports()[0].GetIoErrors())
	require.True(t, tn.n.sinks[0].AcceptsWrites())
}

func TestDeviceErrorsAreToldApart(t *testing.T) {
	path := func(no syscall.Errno) error { return &os.PathError{Op: "read", Path: "x", Err: no} }
	for _, no := range []syscall.Errno{syscall.EIO, syscall.ENODATA, syscall.EROFS} {
		require.True(t, deviceFailed(path(no)), no.Error())
	}
	for _, no := range []syscall.Errno{syscall.ENOENT, syscall.EACCES, syscall.EMFILE, syscall.ENOSPC, syscall.EDQUOT} {
		require.False(t, deviceFailed(path(no)), no.Error())
	}
	require.False(t, deviceFailed(nil))
}

// A connection that times out has a number a disk has too.
func TestBrokenConnectionIsNoDeviceError(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/faults/connection"
	body := readerFunc(func([]byte) (int, error) {
		return 0, &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ETIMEDOUT)}
	})
	p := tn.open(key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), body)
	wait(t, p.done, "the request ends")
	require.Equal(t, http.StatusServiceUnavailable, p.Code)
	require.Zero(t, tn.n.deviceReports()[0].GetIoErrors())
}

// A read that fails for any other reason than the file being gone says nothing
// about the file (§14): the CP would take its lamina for lost.
func TestReadErrorIsNotMissing(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root opens anything")
	}
	for _, indexed := range []bool{true, false} {
		tn := newTimedNode(t)
		s := tn.n.sinks[0]
		key := "laminae/faults/open"
		tn.complete(t, key, make([]byte, 300), "0")
		if !indexed {
			s.Index = NewIndex()
		}
		path := filepath.Join(s.Path, key)
		get := tn.sign(key, api.TokenOp_TOKEN_OP_GET)
		require.NoError(t, os.Chmod(path, 0))
		require.Equal(t, http.StatusServiceUnavailable, tn.do(http.MethodGet, "/"+key, get, nil, nil).Code)
		require.NoError(t, os.Chmod(filepath.Dir(path), 0))
		require.Equal(t, http.StatusServiceUnavailable, tn.do(http.MethodHead, "/"+key, get, nil, nil).Code)
		require.NoError(t, os.Chmod(filepath.Dir(path), 0o755))
		require.NoError(t, os.Chmod(path, 0o644))
		require.Equal(t, []string{"stored"}, tn.events(key))

		require.Equal(t, http.StatusOK, tn.do(http.MethodGet, "/"+key, get, nil, nil).Code)
		require.NoError(t, os.Remove(path))
		require.Equal(t, http.StatusNotFound, tn.do(http.MethodGet, "/"+key, get, nil, nil).Code)
		require.Equal(t, []string{"stored", "missing " + api.MissingReason_MISSING_REASON_NOT_FOUND.String()}, tn.events(key))
	}
}

func TestReadErrorOfTheDeviceIsCounted(t *testing.T) {
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	key := "laminae/faults/read"
	tn.complete(t, key, make([]byte, 300), "0")
	failSyscall(t, unix.SYS_PREAD64, syscall.EIO)
	tn.do(http.MethodGet, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_GET), nil, nil)
	r := tn.n.deviceReports()[0]
	require.NotZero(t, r.GetIoErrors())
	require.Zero(t, r.GetFailedWrites())
	require.Equal(t, []string{"stored"}, tn.events(key))
}

// An upload carried on is one of max_uploads, as a new one is (§12.2).
func TestResumedUploadIsCounted(t *testing.T) {
	tn := newTimedNode(t)
	tn.n.dp.limits.MaxUploads = 1
	s := tn.n.sinks[0]
	first, second := "laminae/faults/first", "laminae/faults/second"
	open := map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}
	tok := tn.sign(first, api.TokenOp_TOKEN_OP_PUT)
	require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+first, tok, open, make([]byte, 4096)).Code)

	reading, end := make(chan struct{}), make(chan struct{})
	began := false
	p := tn.open(second, tn.sign(second, api.TokenOp_TOKEN_OP_PUT), func([]byte) (int, error) {
		if !began {
			began = true
			close(reading)
		}
		<-end

		return 0, os.ErrClosed
	})
	wait(t, reading, "the other upload has the place")
	w := tn.do(http.MethodPut, "/"+first, tok, at(4096), make([]byte, 100))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, "10", w.Header().Get(HdrRetryAfter))
	close(end)
	wait(t, p.done, "the other upload ends")
	require.Zero(t, s.uploads.Load())
	w = tn.do(http.MethodPut, "/"+first, tok, at(4096), make([]byte, 100))
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Zero(t, s.uploads.Load())
}

// CRITICAL is where the sink's free space is, and not what a round once found
// (§21.1): it is over once there is room, whether GC made it or not.
func TestCriticalSinkRecovers(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	free := func(ratio float64) {
		s.mu.Lock()
		s.reserved = s.Capacity - int64(ratio*float64(s.Capacity))
		s.mu.Unlock()
	}
	gc := func() {
		for _, force := range []bool{false, true} {
			_, err := tn.n.gcRound(t.Context(), s, api.GcReason_GC_REASON_PRESSURE, force)
			require.NoError(t, err)
		}
	}
	free(0.04)
	require.Equal(t, api.Pressure_PRESSURE_RECLAIM, s.Pressure())
	require.True(t, s.AcceptsWrites())
	free(0.02)
	gc()
	require.Equal(t, api.Pressure_PRESSURE_CRITICAL, s.Pressure())
	require.False(t, s.AcceptsWrites())
	free(0.04)
	gc()
	require.Equal(t, api.Pressure_PRESSURE_CRITICAL, s.Pressure(), "not back and forth at the edge")
	free(0.06)
	require.Equal(t, api.Pressure_PRESSURE_NORMAL, s.Pressure())
	require.True(t, s.AcceptsWrites())
	free(0.04)
	require.Equal(t, api.Pressure_PRESSURE_RECLAIM, s.Pressure())
}
