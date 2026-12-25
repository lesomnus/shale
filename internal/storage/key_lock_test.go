package storage

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
)

// The CP's changes to a file, and a request's reads of it, beside a writer.

// once runs f the first time the key's file is at that step.
func (tn timedNode) once(step commitStep, key string, f func()) (ran *bool) {
	ran = new(bool)
	tn.n.dp.pause = func(at commitStep, k string) {
		if at == step && k == key && !*ran {
			*ran = true
			f()
		}
	}

	return ran
}

// An upload that commits between a read's two looks at the file: complete is
// said only with all of its bytes.
func TestReadWhileCommitting(t *testing.T) {
	for _, op := range []api.TokenOp{api.TokenOp_TOKEN_OP_PUT, api.TokenOp_TOKEN_OP_GET} {
		tn := newTimedNode(t)
		key := "laminae/lock/read"
		put := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
		require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+key, put, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 4096)).Code)
		ran := tn.once(stepRead, key, func() {
			require.Equal(t, http.StatusCreated, tn.do(http.MethodPut, "/"+key, put, at(4096), make([]byte, 5000)).Code)
		})
		method := http.MethodHead
		if op == api.TokenOp_TOKEN_OP_GET {
			method = http.MethodGet
		}
		w := tn.do(method, "/"+key, tn.sign(key, op), nil, nil)
		require.True(t, *ran)
		if method == http.MethodGet {
			require.Equal(t, http.StatusNotFound, w.Code, "not complete when it was asked for")
		} else if w.Header().Get(HdrUploadComplete) == "?1" {
			require.Equal(t, "9096", w.Header().Get(HdrUploadOffset))
		}
	}
}

// A deletion waits for the key's writer, and is refused rather than done under
// it: the writer would commit a file that is nowhere.
func TestUnlinkWaitsForTheWriter(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/lock/unlink"
	path := filepath.Join(s.Path, key)
	var during api.DeleteResult
	ran := tn.once(stepSynced, key, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		during = tn.n.unlink(ctx, s, key)
	})
	tn.complete(t, key, make([]byte, 700), "0")
	require.True(t, *ran)
	require.Equal(t, api.DeleteResult_DELETE_RESULT_FAILED, during)
	require.FileExists(t, path)
	require.Equal(t, 1, s.Index.Len())

	require.Equal(t, api.DeleteResult_DELETE_RESULT_DELETED, tn.n.unlink(t.Context(), s, key))
	require.NoFileExists(t, path)
	require.Zero(t, s.Index.Len())
	require.Equal(t, []string{"stored", "deleted"}, tn.events(key))
	require.Zero(t, tn.entries())
}

// An open upload deleted while nobody writes it is not tracked any more.
func TestUnlinkOfAnOpenUpload(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/lock/open"
	require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 4096)).Code)
	require.Equal(t, 1, tn.entries())
	require.Equal(t, api.DeleteResult_DELETE_RESULT_DELETED, tn.n.unlink(t.Context(), s, key))
	require.Zero(t, tn.entries())
	require.Zero(t, s.reserved)
}

// Dates set while the upload commits: the file is complete and has them.
func TestDatesWhileCommitting(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/lock/dates"
	put := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
	require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+key, put, map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 4096)).Code)
	to := time.Now().Add(time.Hour).Truncate(time.Millisecond).UTC()

	done := make(chan int, 1)
	ran := tn.once(stepRead, key, func() {
		go func() { done <- tn.do(http.MethodPut, "/"+key, put, at(4096), make([]byte, 100)).Code }()
		// It commits now, if nothing keeps it from the key.
		select {
		case code := <-done:
			done <- code
		case <-time.After(200 * time.Millisecond):
		}
	})
	require.NoError(t, tn.n.setDates(t.Context(), s, key, timestamppb.New(to), nil))
	require.True(t, *ran)
	select {
	case code := <-done:
		require.Equal(t, http.StatusCreated, code)
	case <-time.After(patience):
		t.Fatal("the upload did not end")
	}
	rec, err := ReadRecordPath(filepath.Join(s.Path, key))
	require.NoError(t, err)
	require.Equal(t, api.RecordState_RECORD_STATE_COMPLETE, rec.GetState())
	require.Equal(t, to.UnixMilli(), rec.GetDateExpiredMs())
	e, ok := s.Index.Get(key)
	require.True(t, ok)
	require.Equal(t, to, e.Expired)
}

// Dates set on an idle open upload are in what the abandon rule makes of it.
func TestDatesOfAnOpenUpload(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/lock/idle"
	require.Equal(t, http.StatusNoContent, tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT, live), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?0"}, make([]byte, 4096)).Code)
	to := time.Now().Add(time.Hour).Truncate(time.Millisecond).UTC()
	require.NoError(t, tn.n.setDates(t.Context(), s, key, timestamppb.New(to), nil))
	tn.sweepNow(t, key)
	e, ok := s.Index.Get(key)
	require.True(t, ok)
	require.Equal(t, to, e.Expired)
}

// A file deleted while its dates are set leaves no entry behind.
func TestDatesWhileDeleting(t *testing.T) {
	tn := newTimedNode(t)
	s := tn.n.sinks[0]
	key := "laminae/lock/deleted"
	tn.complete(t, key, make([]byte, 300), "0")
	done := make(chan struct{})
	tn.once(stepDated, key, func() {
		go func() {
			defer close(done)
			tn.n.unlink(t.Context(), s, key)
		}()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
		}
	})
	tn.n.setDates(t.Context(), s, key, timestamppb.Now(), nil)
	wait(t, done, "the deletion ends")
	_, err := os.Stat(filepath.Join(s.Path, key))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Zero(t, s.Index.Len())
}
