package storage

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/pdid"
)

// starts is a node with those sinks, up to where it has opened them. It is not
// in development mode.
func starts(t *testing.T, state string, paths ...string) (*Node, error) {
	t.Helper()
	cfg := Config{StateDir: state, Log: slog.New(slog.DiscardHandler)}
	for _, p := range paths {
		cfg.Sinks = append(cfg.Sinks, SinkConfig{Path: p, Capacity: 1 << 30, Device: "disk"})
	}
	n, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, n.agent.Init())
	err = n.openSinks()
	t.Cleanup(func() {
		for _, s := range n.sinks {
			s.Close()
		}
	})

	return n, err
}

// A path that had a sink and has none is a disk that is not mounted: the node
// does not start on it (§28.4). One that never had any is a new sink.
func TestStartWithoutADisk(t *testing.T) {
	state := t.TempDir()
	a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
	n, err := starts(t, state, a)
	require.NoError(t, err, "a path that is not there, and never was")
	was := n.sinks[0].Id
	n, err = starts(t, state, a)
	require.NoError(t, err)
	require.Equal(t, was, n.sinks[0].Id)

	unmount(t, a)
	require.NoError(t, os.Mkdir(b, 0o755))
	_, err = starts(t, state, b, a)
	require.ErrorContains(t, err, was.String())
	require.ErrorContains(t, err, AcceptFile)
	empty(t, a)
	empty(t, b)
	require.NoError(t, os.Remove(a))
	_, err = starts(t, state, a)
	require.ErrorContains(t, err, was.String(), "nor where the mount point is gone too")
	require.NoDirExists(t, a)

	mount(t, a)
	n, err = starts(t, state, a, b)
	require.NoError(t, err, "back, beside a new one")
	require.Equal(t, was, n.sinks[0].Id)
	second := n.sinks[1].Id

	// The disks at each other's paths.
	require.NoError(t, os.Rename(a, a+".x"))
	require.NoError(t, os.Rename(b, a))
	require.NoError(t, os.Rename(a+".x", b))
	n, err = starts(t, state, a, b)
	require.NoError(t, err)
	require.Equal(t, []pdid.Id{second, was}, []pdid.Id{n.sinks[0].Id, n.sinks[1].Id})
}

// Another disk where one was takes the operator's word, once.
func TestStartWithAnotherDisk(t *testing.T) {
	state, a := t.TempDir(), filepath.Join(t.TempDir(), "a")
	n, err := starts(t, state, a)
	require.NoError(t, err)
	first := n.sinks[0].Id
	unmount(t, a)
	accept := filepath.Join(a, AcceptFile)
	require.NoError(t, os.WriteFile(accept, nil, 0o644))
	n, err = starts(t, state, a)
	require.NoError(t, err)
	require.NotEqual(t, first, n.sinks[0].Id)
	require.NoFileExists(t, accept)

	// A disk with a sink of its own.
	mount(t, a)
	_, err = starts(t, state, a)
	require.ErrorContains(t, err, first.String())
	require.NoError(t, os.WriteFile(accept, nil, 0o644))
	n, err = starts(t, state, a)
	require.NoError(t, err)
	require.Equal(t, first, n.sinks[0].Id)
}

// A node that ran before it kept a book: its sinks are taken as they are, and a
// path without one is not taken for new.
func TestStartAfterAnUpgrade(t *testing.T) {
	dir := t.TempDir()
	labelled, bare := filepath.Join(dir, "labelled"), filepath.Join(dir, "bare")
	s, err := OpenSink(SinkConfig{Path: labelled, Device: "disk"}, DefaultWatermarks)
	require.NoError(t, err)
	s.Close()
	book, err := openBook(t.TempDir())
	require.NoError(t, err)
	found := map[string]string{labelled: s.Id.String()}
	require.NoError(t, book.admitSink(labelled, true, found))
	require.ErrorContains(t, book.admitSink(bare, true, found), "may not be mounted")
	require.NoError(t, book.admitSink(bare, false, found), "a node that never ran")
	require.NoError(t, book.put(s))
	book, err = openBook(filepath.Dir(book.path))
	require.NoError(t, err)
	require.NoError(t, book.admitSink(bare, true, found), "a path added later")
}
