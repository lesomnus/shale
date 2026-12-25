package storage

import (
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
)

// The node serves while the startup scan runs (§29). These put what a request
// or the CP does to a file exactly between the scan's reads of it.

func (tn timedNode) complete(t *testing.T, key string, body []byte, offset string) {
	t.Helper()
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered)
	w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: offset}, body)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
}

// events are the kinds queued for the CP on the key, in order.
func (tn timedNode) events(key string) []string {
	o := tn.n.outbox
	o.mu.Lock()
	defer o.mu.Unlock()
	out := []string{}
	for _, ev := range o.q {
		switch {
		case ev.GetStored().GetLaminaKey() == key:
			out = append(out, "stored")
		case ev.GetDeleted().GetLaminaKey() == key:
			out = append(out, "deleted")
		case ev.GetMissing().GetLaminaKey() == key:
			out = append(out, "missing "+ev.GetMissing().GetReason().String())
		}
	}

	return out
}

// at runs f once, when the scan is at that step with the key's file.
func (tn timedNode) at(step scanStep, key string, f func()) (ran *bool) {
	ran = new(bool)
	tn.n.sinks[0].Index.pause = func(at scanStep, k string) {
		if at == step && k == key && !*ran {
			*ran = true
			f()
		}
	}

	return ran
}

func TestScanKeepsAFileCommittedBetweenItsReads(t *testing.T) {
	for name, meanwhile := range map[string]struct {
		before func(t *testing.T, tn timedNode, key string)
		do     func(t *testing.T, tn timedNode, key string)
	}{
		"the upload completes": {
			before: func(t *testing.T, tn timedNode, key string) {
				tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT, buffered)
				w := tn.do(http.MethodPut, "/"+key, tok, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, nil)
				require.Equal(t, http.StatusNoContent, w.Code)
			},
			do: func(t *testing.T, tn timedNode, key string) { tn.complete(t, key, make([]byte, 700), "0") },
		},
		"deleted and stored again": {
			before: func(t *testing.T, tn timedNode, key string) { tn.complete(t, key, make([]byte, 300), "0") },
			do: func(t *testing.T, tn timedNode, key string) {
				require.Equal(t, api.DeleteResult_DELETE_RESULT_DELETED, tn.n.unlink(t.Context(), tn.n.sinks[0], key))
				tn.complete(t, key, make([]byte, 700), "0")
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			tn := newTimedNode(t)
			s := tn.n.sinks[0]
			key := "laminae/scan/committed"
			meanwhile.before(t, tn, key)
			ran := tn.at(scanBetweenReads, key, func() { meanwhile.do(t, tn, key) })
			tn.n.scan(t.Context(), s)
			require.True(t, *ran)

			path, err := s.FilePath(key)
			require.NoError(t, err)
			require.FileExists(t, path, "the scan removed a committed file")
			require.NotContains(t, tn.events(key), "missing "+api.MissingReason_MISSING_REASON_DAMAGED.String())
			e, ok := s.Index.Get(key)
			require.True(t, ok)
			require.EqualValues(t, 700, e.Size)
			require.Zero(t, tn.entries())
		})
	}
}

// A file deleted, or given other dates, while the scan indexes it: the index
// is as the device is, not as the scan first read it.
func TestScanIndexesWhatIsThereByThen(t *testing.T) {
	restart := func(tn timedNode) *Sink {
		// As a node that starts: the file is there, the index knows nothing.
		s := tn.n.sinks[0]
		s.Index = NewIndex()

		return s
	}
	t.Run("deleted", func(t *testing.T) {
		tn := newTimedNode(t)
		key := "laminae/scan/deleted"
		tn.complete(t, key, make([]byte, 300), "0")
		s := restart(tn)
		ran := tn.at(scanBeforeAdd, key, func() {
			require.Equal(t, api.DeleteResult_DELETE_RESULT_DELETED, tn.n.unlink(t.Context(), s, key))
		})
		_, err := s.Index.Scan(t.Context(), s, nil, nil)
		require.NoError(t, err)
		require.True(t, *ran)
		require.Zero(t, s.Index.Len(), "indexed, and not there")
	})
	t.Run("dates", func(t *testing.T) {
		tn := newTimedNode(t)
		key := "laminae/scan/dates"
		tn.complete(t, key, make([]byte, 300), "0")
		s := restart(tn)
		to := time.Now().Add(1000 * time.Hour).Truncate(time.Millisecond).UTC()
		ran := tn.at(scanBeforeAdd, key, func() { require.NoError(t, tn.n.setDates(t.Context(), s, key, timestamppb.New(to), nil)) })
		_, err := s.Index.Scan(t.Context(), s, nil, nil)
		require.NoError(t, err)
		require.True(t, *ran)
		e, ok := s.Index.Get(key)
		require.True(t, ok)
		require.Equal(t, to, e.Expired)
	})
}

// A file whose size disagrees is removed under its key's upload: not while a
// request has the key, and not once it is another file.
func TestScanJudgesADamagedFileUnderItsKey(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/scan/damaged"
	tn.complete(t, key, make([]byte, 300), "0")
	path, err := s.FilePath(key)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, 100))
	s.Index = NewIndex()
	res, err := s.Index.Scan(t.Context(), s, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{key}, res.Damaged)

	d := tn.n.dp
	u := d.enter(s, key, nil)
	u.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.removeDamaged(t.Context(), s, res.Damaged)
	}()
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()

		return u.refs == 2
	}, patience, time.Millisecond)
	require.FileExists(t, path, "removed under whoever has the key")
	// It is stored anew by then.
	require.NoError(t, os.Truncate(path, 300))
	u.mu.Unlock()
	wait(t, done, "the damaged file is judged")
	d.leave(u, nil)
	require.FileExists(t, path)

	require.NoError(t, os.Truncate(path, 100))
	d.removeDamaged(t.Context(), s, res.Damaged)
	require.NoFileExists(t, path)
	d.removeDamaged(t.Context(), s, res.Damaged)
	require.Equal(t, []string{"stored", "missing " + api.MissingReason_MISSING_REASON_DAMAGED.String()}, tn.events(key))
	require.Zero(t, tn.entries())
}

// Replaying the commits a crash may have lost (§12.4) says nothing of a file
// deleted since: its deletion is already queued.
func TestReplaySkipsADeletedFile(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	gone, kept := "laminae/scan/gone", "laminae/scan/kept"
	tn.complete(t, gone, make([]byte, 300), "0")
	tn.complete(t, kept, make([]byte, 300), "0")
	entries := s.Index.Snapshot()
	require.Equal(t, api.DeleteResult_DELETE_RESULT_DELETED, tn.n.unlink(t.Context(), s, gone))
	tn.n.replay(s, entries)
	require.Equal(t, []string{"stored", "deleted"}, tn.events(gone))
	require.Equal(t, []string{"stored", "stored"}, tn.events(kept))
}
