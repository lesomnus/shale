package storage

import (
	"bytes"
	"crypto/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lesomnus/shale/api"
)

// The same on a disk: an ext4 on a loop device, which root alone may mount.
//
//	go test -c -o /tmp/storage.test ./internal/storage && sudo /tmp/storage.test -test.run OnADisk -test.v

type disk struct{ img, at string }

func newDisk(t *testing.T, at string) disk {
	t.Helper()
	if os.Getuid() != 0 {
		t.Skip("mounting takes root")
	}
	d := disk{img: filepath.Join(t.TempDir(), "disk.img"), at: at}
	run(t, "truncate", "-s", "64M", d.img)
	run(t, "mkfs.ext4", "-q", "-F", "-I", "512", d.img)
	require.NoError(t, os.MkdirAll(at, 0o755))
	d.mount(t)
	t.Cleanup(func() {
		// The loop device goes with its mount.
		for exec.Command("umount", "-l", at).Run() == nil {
		}
	})

	return d
}

func (d disk) mount(t *testing.T) { t.Helper(); run(t, "mount", "-o", "loop", d.img, d.at) }

func run(t *testing.T, name string, args ...string) {
	t.Helper()
	out, err := exec.Command(name, args...).CombinedOutput()
	require.NoError(t, err, "%s %v: %s", name, args, out)
}

func nodeOnADisk(t *testing.T) (timedNode, disk) {
	t.Helper()
	d := newDisk(t, filepath.Join(t.TempDir(), "mnt"))
	tn := newTimedNode(t)
	tn.n.sinks[0].Close()
	s, err := OpenSink(SinkConfig{Path: d.at}, DefaultWatermarks)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	require.True(t, s.Caps.GetOdirect())
	delete(tn.n.byId, tn.n.sinks[0].Id)
	tn.n.sinks[0], tn.n.byId[s.Id] = s, s
	sign := tn.sign
	tn.sign = func(key string, op api.TokenOp, edit ...func(*api.TokenClaims)) string {
		return sign(key, op, append(edit, func(c *api.TokenClaims) { c.SetSinkId(s.Id.Bytes()) })...)
	}

	return tn, d
}

func TestUnmountOnADisk(t *testing.T) {
	tn, d := nodeOnADisk(t)
	s := tn.n.sinks[0]
	key, other := "laminae/disk/2026/kept", "laminae/disk/2026/other"
	tn.complete(t, key, make([]byte, 1000), "0")
	require.Error(t, exec.Command("umount", d.at).Run(), "busy while the node has the sink")
	require.NoError(t, s.Present())

	run(t, "umount", "-l", d.at)
	w := tn.do(http.MethodPut, "/"+other, tn.sign(other, api.TokenOp_TOKEN_OP_PUT), whole, make([]byte, 10000))
	require.Equal(t, StatusElsewhere, w.Code)
	get := tn.sign(key, api.TokenOp_TOKEN_OP_GET)
	require.Equal(t, http.StatusServiceUnavailable, tn.do(http.MethodGet, "/"+key, get, nil, nil).Code)
	require.Equal(t, []string{"stored"}, tn.events(key))
	empty(t, d.at)
	require.Error(t, s.Recheck())

	// The node starts neither on the mount point, nor on another disk there.
	state := t.TempDir()
	d.mount(t)
	require.NoError(t, s.Recheck())
	require.Equal(t, http.StatusOK, tn.do(http.MethodGet, "/"+key, get, nil, nil).Code)
	s.Close()
	n, err := starts(t, state, d.at)
	require.NoError(t, err)
	require.Equal(t, s.Id, n.sinks[0].Id)
	n.sinks[0].Close()
	run(t, "umount", d.at)
	_, err = starts(t, state, d.at)
	require.ErrorContains(t, err, s.Id.String())
	empty(t, d.at)
	newDisk(t, d.at)
	_, err = starts(t, state, d.at)
	require.ErrorContains(t, err, s.Id.String())
}

// What was answered 201 is there after the power goes: the filesystem is shut
// down without another write, and mounted again.
func TestPowerLossOnADisk(t *testing.T) {
	const (
		shutdown   = 0x8004587d // EXT4_IOC_SHUTDOWN
		noLogFlush = 2
	)
	tn, d := nodeOnADisk(t)
	key := "laminae/disk/2026/12/25/00/lost"
	body := make([]byte, 300001)
	rand.Read(body)
	w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), whole, body)
	require.Equal(t, http.StatusCreated, w.Code)

	f, err := os.Open(d.at)
	require.NoError(t, err)
	require.NoError(t, unix.IoctlSetPointerInt(int(f.Fd()), shutdown, noLogFlush))
	f.Close()
	next := "laminae/disk/2026/next"
	w = tn.do(http.MethodPut, "/"+next, tn.sign(next, api.TokenOp_TOKEN_OP_PUT), whole, body)
	require.Equal(t, StatusElsewhere, w.Code, "%s", w.Body)
	require.NotZero(t, tn.n.deviceReports()[0].GetIoErrors())

	tn.n.sinks[0].Close()
	run(t, "umount", d.at)
	d.mount(t)
	path := filepath.Join(d.at, key)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(body, got))
	rec, err := ReadRecordPath(path)
	require.NoError(t, err)
	require.Equal(t, api.RecordState_RECORD_STATE_COMPLETE, rec.GetState())
}

func TestFullOnADisk(t *testing.T) {
	tn, d := nodeOnADisk(t)
	s := tn.n.sinks[0]
	s.Marks = Watermarks{} // the pressure state does not get there first
	fill, err := os.Create(filepath.Join(d.at, "fill"))
	require.NoError(t, err)
	defer fill.Close()
	block := make([]byte, 1<<20)
	for err == nil {
		_, err = fill.Write(block)
	}
	require.ErrorIs(t, err, syscall.ENOSPC)
	require.NoError(t, fill.Sync())
	key := "laminae/disk/full"
	w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), whole, make([]byte, 1<<20))
	require.Equal(t, StatusElsewhere, w.Code, "%s", w.Body)
	require.Zero(t, tn.n.deviceReports()[0].GetIoErrors())
}
