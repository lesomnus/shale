package storage

import (
	"context"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
)

// unmount is umount, as the node sees it: the mount point is an empty
// directory, and the disk is elsewhere.
func unmount(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.Rename(path, path+".disk"))
	require.NoError(t, os.Mkdir(path, 0o755))
}

func mount(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.RemoveAll(path))
	require.NoError(t, os.Rename(path+".disk", path))
}

func empty(t *testing.T, path string) {
	t.Helper()
	vs, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Empty(t, vs, "nothing is made where the disk was")
}

// A sink whose disk went away takes nothing and says nothing of its files, and
// is in service again once its disk is back.
func TestUnmountedSink(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	c := &control{n: tn.n}
	stored, other := "laminae/gone/stored", "laminae/gone/other"
	tn.complete(t, stored, make([]byte, 300), "0")
	open := "laminae/gone/open"
	put := tn.sign(open, api.TokenOp_TOKEN_OP_PUT)
	require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+open, put, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 4096)).Code)
	unmount(t, s.Path)

	for _, key := range []string{other, stored, open} {
		w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), whole, make([]byte, 10000))
		require.Equal(t, StatusElsewhere, w.Code, w.Body.String())
		for _, m := range []string{http.MethodGet, http.MethodHead} {
			w = tn.do(m, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_GET), nil, nil)
			require.Equal(t, http.StatusServiceUnavailable, w.Code, "unavailable, not missing")
		}
	}
	del, err := c.Delete(t.Context(), api.NodeDeleteRequest_builder{SinkId: s.Id.Bytes(), Keys: []string{stored}}.Build())
	require.NoError(t, err)
	require.Equal(t, api.DeleteResult_DELETE_RESULT_FAILED, del.GetKeys()[0].GetResult(), "absent would confirm the deletion")
	_, err = c.SetDates(t.Context(), api.NodeSetDatesRequest_builder{SinkId: s.Id.Bytes()}.Build())
	require.Equal(t, codes.Unavailable, status.Code(err))
	err = c.Reconcile(api.NodeReconcileRequest_builder{SinkId: s.Id.Bytes(), Deleting: []string{stored}}.Build(), &reconcileStream{})
	require.Equal(t, codes.Unavailable, status.Code(err))
	tn.sweepNow(t, open)
	require.Equal(t, 1, tn.entries())
	empty(t, s.Path)
	require.Equal(t, []string{"stored"}, tn.events(stored))
	require.Empty(t, tn.events(other))

	require.Empty(t, tn.n.sinkReports(), "as a disk that was pulled (§28.3)")
	require.Empty(t, tn.n.deviceReports())
	require.Len(t, tn.n.warnings(), 1)
	require.Contains(t, tn.n.warnings()[0], s.Id.String())

	// Another disk at the path is not the sink.
	oth, err := OpenSink(SinkConfig{Path: s.Path, Device: s.DeviceId}, DefaultWatermarks)
	require.NoError(t, err)
	oth.Close()
	require.Error(t, s.Recheck())

	mount(t, s.Path)
	require.Error(t, s.Present(), "a request does not take it back")
	require.NoError(t, s.Recheck())
	require.Len(t, tn.n.sinkReports(), 1)
	require.Empty(t, tn.n.warnings())
	w := tn.do(http.MethodPut, "/"+open, put, at(4096), make([]byte, 100))
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, http.StatusOK, tn.do(http.MethodGet, "/"+stored, tn.sign(stored, api.TokenOp_TOKEN_OP_GET), nil, nil).Code)
}

// The disk goes while an upload is on its way.
func TestSinkGoneUnderAnUpload(t *testing.T) {
	for name, step := range map[string]commitStep{"as the file is made": stepCreated, "before the commit": stepWritten} {
		t.Run(name, func(t *testing.T) {
			tn := newTimedNode(t)
			s := tn.n.sinks[0]
			key := "laminae/gone/under"
			tn.once(step, key, func() { unmount(t, s.Path) })
			w := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), whole, make([]byte, 10000))
			require.GreaterOrEqual(t, w.Code, 400)
			require.Empty(t, tn.events(key))
			empty(t, s.Path)
		})
	}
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

func (s *reconcileStream) records() (n int) {
	for _, v := range s.got {
		if v.HasRecord() {
			n++
		}
	}

	return n
}
