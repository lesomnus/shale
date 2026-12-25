package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/shale/api"
)

// A node asked to reconcile before its startup scan is done, or whose scan did
// not see everything, does not know yet and says so.
func TestReconcileWaitsForTheScan(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/scan/reconcile"
	tn.complete(t, key, make([]byte, 300), "0")
	s.Index = NewIndex() // the node restarted, and has not scanned

	ask := func() (int, error) {
		st := &reconcileStream{}
		err := (&control{n: tn.n}).Reconcile(api.NodeReconcileRequest_builder{SinkId: s.Id.Bytes()}.Build(), st)

		return st.records(), err
	}
	refused := func(why string) {
		t.Helper()
		n, err := ask()
		require.Equal(t, codes.Unavailable, status.Code(err), why)
		require.Zero(t, n)
	}
	refused("not scanned")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := s.Index.Scan(ctx, s, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	refused("cancelled")

	unmount(t, s.Path)
	_, err = s.Index.Scan(t.Context(), s, nil, nil)
	require.Error(t, err)
	mount(t, s.Path)
	require.NoError(t, s.Recheck())
	refused("the disk was not there")

	if os.Getuid() != 0 {
		dir := filepath.Dir(filepath.Join(s.Path, key))
		require.NoError(t, os.Chmod(dir, 0))
		old := scanRetry
		scanRetry = [2]time.Duration{10 * time.Millisecond, 10 * time.Millisecond}
		defer func() { scanRetry = old }()
		done := make(chan struct{})
		go func() {
			defer close(done)
			tn.n.scan(t.Context(), s)
		}()
		require.Eventually(t, func() bool { return len(s.Report().GetWarnings()) > 0 }, patience, time.Millisecond)
		refused("a directory could not be read")
		require.NoError(t, os.Chmod(dir, 0o755))
		wait(t, done, "the scan is done again")
		require.Empty(t, s.Report().GetWarnings())
	} else {
		tn.n.scan(t.Context(), s)
	}
	n, err := ask()
	require.NoError(t, err)
	require.Equal(t, 1, n)
}
