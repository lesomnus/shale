package producer

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/internal/storage"
)

// interruptedNode takes a live request for as long as `hold`, then answers
// 503 or drops it, and takes the next one whole. It answers no HEAD.
func interruptedNode(t *testing.T, hold time.Duration, end func(w http.ResponseWriter, took int64)) (*httptest.Server, *atomic.Int32, *atomic.Int64) {
	t.Helper()
	var puts atomic.Int32
	var from atomic.Int64
	n := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if puts.Add(1) == 1 {
			var took int64
			buf := make([]byte, 4<<10)
			for until := time.Now().Add(hold); time.Now().Before(until); {
				k, err := r.Body.Read(buf)
				took += int64(k)
				if err != nil {
					break
				}
			}
			end(w, took)
			return
		}
		off, _ := strconv.ParseInt(r.Header.Get(storage.HdrUploadOffset), 10, 64)
		from.Store(off)
		io.Copy(io.Discard, r.Body)
		w.Header().Set(storage.HdrUploadComplete, "?1")
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(n.Close)

	return n, &puts, &from
}

// A live request that the node took for longer than resume_timeout and then
// had to end is progress for as long as it ran: the upload goes on at the
// same node, from the offset the 503 says (§12.5) where it says one. It was
// given up at once (#411).
func TestUploadGoesOnAfterALongRequest(t *testing.T) {
	const resume = time.Second
	for name, end := range map[string]func(w http.ResponseWriter, took int64){
		"503 with the offset": func(w http.ResponseWriter, took int64) {
			w.Header().Set(storage.HdrUploadOffset, strconv.FormatInt(took, 10))
			w.Header().Set(storage.HdrRetryAfter, "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		},
		"503": func(w http.ResponseWriter, _ int64) {
			w.Header().Set(storage.HdrRetryAfter, "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		},
		"dropped": func(http.ResponseWriter, int64) { panic(http.ErrAbortHandler) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n, puts, from := interruptedNode(t, 2*resume, end)
			seg := NewSegment(time.Now(), []byte("tables"))
			go func() {
				for range 40 {
					seg.Write(bytes.Repeat([]byte{1}, 8<<10))
					time.Sleep(100 * time.Millisecond)
				}
				seg.Close(time.Now())
			}()
			u := &Uploader{Cfg: UploadConfig{ResumeTimeout: resume}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
			res := u.Upload(context.Background(), allocationAt(t, n.Listener.Addr().String(), "laminae/long"), seg)
			require.True(t, res.Stored, "%v", res.Err)
			require.Equal(t, 1, res.Attempts, "at the same node")
			require.Equal(t, int32(2), puts.Load())
			if name == "503 with the offset" {
				require.Positive(t, from.Load(), "from where the node stands")
			}
		})
	}
}

// A node that takes a live segment's bytes and never keeps any, however it
// says so, is given up after resume_timeout all the same: growing requests
// are no progress of their own.
func TestUploadGivesUpANodeThatKeepsNothing(t *testing.T) {
	const resume = time.Second
	n := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			io.CopyN(io.Discard, r.Body, 4<<10)
			w.Header().Set(storage.HdrUploadOffset, "0")
		}
		w.Header().Set(storage.HdrRetryAfter, "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer n.Close()
	seg := NewSegment(time.Now(), []byte("tables"))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			seg.Write(bytes.Repeat([]byte{1}, 8<<10))
			time.Sleep(50 * time.Millisecond)
		}
	}()
	u := &Uploader{Cfg: UploadConfig{ResumeTimeout: resume, PlacementRetries: 1}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
	began := time.Now()
	res := u.Upload(ctx, allocationAt(t, n.Listener.Addr().String(), "laminae/nothing"), seg)
	require.False(t, res.Stored)
	require.NoError(t, ctx.Err())
	require.Less(t, time.Since(began), 10*resume)
}
