package storage

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/lesomnus/shale/api"
)

// Reproductions of the v0.1.0 data-path audit. Each states what should hold
// and fails today, so they run only under SHALE_AUDIT_REPRO=1.
func auditRepro(t *testing.T, finding string) {
	t.Helper()
	if os.Getenv("SHALE_AUDIT_REPRO") == "" {
		t.Skip("repro for audit finding " + finding)
	}
}

// failSyscall makes a syscall answer EIO for the whole process, from now on
// (seccomp), as a failing disk would.
func failSyscall(t *testing.T, nr uint32) {
	t.Helper()
	filter := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, K: nr, Jt: 0, Jf: 1},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ERRNO | uint32(unix.EIO)},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
	}
	prog := unix.SockFprog{Len: uint16(len(filter)), Filter: &filter[0]}
	runtime.LockOSThread()
	require.NoError(t, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))
	_, _, e := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, unix.SECCOMP_FILTER_FLAG_TSYNC, uintptr(unsafe.Pointer(&prog)))
	require.Zero(t, e)
	runtime.KeepAlive(filter)
}

// inChild runs the test again in a process of its own, since a seccomp
// filter cannot be taken off; it answers true in the child.
func inChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv("SHALE_AUDIT_CHILD") == t.Name() {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run", "^"+t.Name()+"$", "-test.v")
	cmd.Env = append(os.Environ(), "SHALE_AUDIT_CHILD="+t.Name(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	return false
}

// A commit whose fsync failed is not a commit: the retry must not be told
// the lamina is stored. Today the record says COMPLETE before the fsync, so
// the retry reads that and answers 200 with completion; the lamina is in no
// index and no event says so, and the abandon sweep then deletes it.
func TestAuditFsyncFailureIsNotACommit(t *testing.T) {
	auditRepro(t, "fsync-then-200")
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	key := "laminae/audit/fsync"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, func(c *api.TokenClaims) { c.SetMode(api.UploadMode_UPLOAD_MODE_BUFFERED) })
	hdr := map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}
	failSyscall(t, unix.SYS_FSYNC)

	w := tn.do(http.MethodPut, "/"+key, tok, hdr, make([]byte, 10000))
	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	w = tn.do(http.MethodPut, "/"+key, tok, hdr, make([]byte, 10000))
	t.Logf("the retry: %d, Upload-Complete %s", w.Code, w.Header().Get(HdrUploadComplete))
	_, indexed := tn.n.sinks[0].Index.Get(key)
	t.Logf("indexed: %v, events: %d", indexed, tn.n.outbox.Len())
	stored := w.Code < 300 && w.Header().Get(HdrUploadComplete) == "?1"

	if u := tn.entry(key); u != nil {
		u.last = time.Now().Add(-time.Hour)
	}
	tn.n.dp.sweepAbandoned(context.Background())
	_, err := os.Stat(filepath.Join(tn.n.sinks[0].Path, key))
	t.Logf("after the abandon sweep: %v", err)
	if stored {
		require.NoError(t, err, "a file the producer was told is stored was deleted by the abandon sweep")
		require.True(t, indexed, "a file the producer was told is stored is in the index")
	}
}

// A device that fails a write is said to have failed: §13 has the producer
// leave such a sink at once, and §27 scores the device. Today the answer is
// the 503 of a broken connection, and no counter moves.
func TestAuditWriteErrorIsReported(t *testing.T) {
	auditRepro(t, "io-errors-unreported")
	if !inChild(t) {
		return
	}
	tn := newTimedNode(t)
	key := "laminae/audit/eio"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, func(c *api.TokenClaims) { c.SetMaxLength(64 << 20) })
	failSyscall(t, unix.SYS_PWRITE64)
	w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, make([]byte, 20<<20))
	t.Logf("%d Retry-After=%s %s", w.Code, w.Header().Get(HdrRetryAfter), strings.TrimSpace(w.Body.String()))
	r := tn.n.deviceReports()[0]
	require.NotZero(t, r.GetIoErrors()+r.GetFailedWrites(), "the heartbeat says the device failed a write")
}

// A sink that went CRITICAL takes writes again once it has room. Today
// `critical` is a latch: Pressure answers CRITICAL while it is set, and a
// round returns before clearing it when the sink is above its target.
func TestAuditCriticalSinkRecovers(t *testing.T) {
	auditRepro(t, "critical-latch")
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	ctx := context.Background()
	s.Reserve(s.Capacity - 1<<20) // under critical, nothing to reclaim
	_, err := tn.n.gcRound(ctx, s, api.GcReason_GC_REASON_PRESSURE, false)
	require.NoError(t, err)
	require.False(t, s.AcceptsWrites())

	s.Reserve(-(s.Capacity - 1<<20)) // the room is back
	capacity, free := s.Free()
	require.Greater(t, float64(free), 0.5*float64(capacity))
	for range 3 { // what gcLoop does every gc_interval, and what `shale gc run` asks
		if s.Pressure() == api.Pressure_PRESSURE_NORMAL {
			s.critical.Store(false)
			continue
		}
		_, err = tn.n.gcRound(ctx, s, api.GcReason_GC_REASON_PRESSURE, false)
		require.NoError(t, err)
		_, err = tn.n.gcRound(ctx, s, api.GcReason_GC_REASON_PRESSURE, true)
		require.NoError(t, err)
	}
	require.True(t, s.AcceptsWrites(), "%d%% free and still %s", 100*free/capacity, s.Pressure())
}

// A read that fails for any other reason than the file being gone says
// nothing about the file. Today every open error is LaminaMissing/NOT_FOUND,
// on which the CP marks the lamina LOST: too many open files, or EIO.
func TestAuditReadErrorIsNotMissing(t *testing.T) {
	auditRepro(t, "read-error-is-lost")
	if os.Getuid() == 0 {
		t.Skip("root opens anything")
	}
	tn := newTimedNode(t)
	key := "laminae/audit/open"
	w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, make([]byte, 10000))
	require.Equal(t, http.StatusCreated, w.Code)
	path := filepath.Join(tn.n.sinks[0].Path, key)
	require.NoError(t, os.Chmod(path, 0))
	w = tn.do(http.MethodGet, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_GET), nil, nil)
	require.NoError(t, os.Chmod(path, 0o644))
	t.Logf("GET: %d", w.Code)
	for _, ev := range tn.n.outbox.q {
		require.Nil(t, ev.GetMissing(), "a file that is on the device was reported missing")
	}
}

// A sink whose disk went away takes nothing: today a PUT makes the
// directories again on whatever is under the mount point and is a 201.
func TestAuditUnmountedSinkRefuses(t *testing.T) {
	auditRepro(t, "unmounted-sink")
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	require.NoError(t, os.Rename(s.Path, s.Path+".disk")) // umount: the mount point is an empty directory
	require.NoError(t, os.Mkdir(s.Path, 0o755))
	key := "laminae/audit/unmounted"
	w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, make([]byte, 10000))
	require.GreaterOrEqual(t, w.Code, 500, "stored under the mount point, on the wrong disk")
}

type reconcileStream struct {
	grpc.ServerStream
	got []*api.NodeReconcileResponse
}

func (s *reconcileStream) Context() context.Context { return context.Background() }
func (s *reconcileStream) Send(v *api.NodeReconcileResponse) error {
	s.got = append(s.got, v)
	return nil
}

// A node asked to reconcile before its startup scan is done does not know
// yet. Today it answers from the index as it is, empty, and the CP takes the
// sink for reconciled.
func TestAuditReconcileBeforeTheScan(t *testing.T) {
	auditRepro(t, "reconcile-before-scan")
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/audit/scan"
	w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, make([]byte, 10000))
	require.Equal(t, http.StatusCreated, w.Code)
	s.Index = NewIndex() // the node restarted, and has not scanned

	st := &reconcileStream{}
	err := (&control{n: tn.n}).Reconcile(api.NodeReconcileRequest_builder{SinkId: s.Id.Bytes()}.Build(), st)
	records := 0
	for _, v := range st.got {
		if v.HasRecord() {
			records++
		}
	}
	require.True(t, err != nil || records == 1, "answered %d of 1 files, and no error", records)
}

// How near the record is to its limit: past it a commit can never succeed.
func TestAuditRecordFits(t *testing.T) {
	id := make([]byte, 16)
	for i := range id {
		id[i] = 0xff
	}
	ms := time.Now().UnixMilli()
	r := api.LaminaRecord_builder{
		FormatVersion: 1, TenantId: id, SiteId: id, SetId: id, SourceId: id, LaminaId: id, AttemptId: id,
		CaptureEpoch: strings.Repeat("f", 36), DateStartedMs: ms, DateEndedMs: ms, DateExpiredMs: ms, DateDeletedMs: ms,
		State: api.RecordState_RECORD_STATE_COMPLETE, Size: 512 << 20, SizeHint: 512 << 20, Mode: api.UploadMode_UPLOAD_MODE_BUFFERED,
		AbandonTimeoutSeconds: 3600, Incomplete: true, Crc32C: true, Checksum: []byte{1, 2, 3, 4}, PlacementVersion: 1 << 20,
	}.Build()
	b, err := EncodeRecord(r)
	require.NoError(t, err)
	t.Log(fmt.Sprintf("the largest record is %d of %d bytes", len(b), RecordMax))
}
