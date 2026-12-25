package producer

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/internal/storage"
)

// Reproductions of the v0.1.0 data-path audit. Each states what should hold
// and fails today, so they run only under SHALE_AUDIT_REPRO=1.
func auditRepro(t *testing.T, finding string) {
	t.Helper()
	if os.Getenv("SHALE_AUDIT_REPRO") == "" {
		t.Skip("repro for audit finding " + finding)
	}
}

func auditSegment(n int) *Segment {
	seg := NewSegment(time.Now(), bytes.Repeat([]byte{7}, n))
	seg.Close(time.Now())

	return seg
}

// A node that closed the lamina itself, without the tail (§15), says so with
// Shale-Incomplete, "and the producer must not treat the segment as stored"
// (§12.5). Today neither the PUT's answer nor the HEAD's is looked at.
func TestAuditIncompleteIsNotStored(t *testing.T) {
	auditRepro(t, "incomplete-is-stored")
	for _, how := range []string{"PUT", "HEAD"} {
		t.Run(how, func(t *testing.T) {
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				if r.Method == http.MethodPut && how == "HEAD" {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				w.Header().Set(storage.HdrUploadComplete, "?1")
				w.Header().Set(storage.HdrUploadOffset, "4096")
				w.Header().Set(storage.HdrIncomplete, "?1")
				w.WriteHeader(http.StatusOK)
			}))
			defer node.Close()
			u := &Uploader{Cfg: UploadConfig{ResumeTimeout: time.Second}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
			res := u.Upload(t.Context(), allocationAt(t, node.Listener.Addr().String(), "laminae/audit"), auditSegment(1<<20))
			require.False(t, res.Stored, "the node holds 4096 bytes of %d and said the lamina is incomplete", 1<<20)
		})
	}
}

// A node that takes the whole body and never answers (its fsync hangs on a
// dying disk) is given up after resume_timeout like one that is silent.
// Today a request has no deadline at all.
func TestAuditSilentNodeIsGivenUp(t *testing.T) {
	auditRepro(t, "silent-node")
	over := make(chan struct{})
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		<-over
	}))
	defer node.Close()
	defer close(over)
	u := &Uploader{Cfg: UploadConfig{ResumeTimeout: 200 * time.Millisecond}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	began := time.Now()
	u.Upload(ctx, allocationAt(t, node.Listener.Addr().String(), "laminae/audit"), auditSegment(1<<20))
	require.NoError(t, ctx.Err(), "still waiting after %s, resume_timeout is 200ms", time.Since(began))
}

// A node that answers 409 with the very offset the request stated makes no
// progress. Today each such answer counts as progress, and is asked again at
// once: the upload neither ends nor waits.
func TestAuditConflictWithoutProgress(t *testing.T) {
	auditRepro(t, "409-loop")
	var puts atomic.Int64
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		puts.Add(1)
		w.Header().Set(storage.HdrUploadOffset, "0")
		w.WriteHeader(http.StatusConflict)
	}))
	defer node.Close()
	u := &Uploader{Cfg: UploadConfig{ResumeTimeout: 200 * time.Millisecond}, Laminae: noLaminae{}, Log: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	u.Upload(ctx, allocationAt(t, node.Listener.Addr().String(), "laminae/audit"), auditSegment(1<<10))
	t.Logf("%d requests", puts.Load())
	require.NoError(t, ctx.Err(), "still at it 15 resume_timeouts later")
}

// The RAM budget bounds what the producer holds (§16) while a node is busy
// too. Today it is looked at only between two uploads of a source, and an
// upload to busy nodes lasts resume_timeout for each candidate and round.
func TestAuditBudgetWhileUploading(t *testing.T) {
	auditRepro(t, "budget-unenforced")
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(storage.HdrRetryAfter, "1")
		http.Error(w, "at the upload limit", http.StatusServiceUnavailable)
	}))
	defer node.Close()
	p, s, _ := dropRuntime(t)
	p.cfg.Buffer = 4 << 20
	p.order = []*source{s}
	p.cfg.Now = time.Now
	p.uploader = &Uploader{Cfg: UploadConfig{ResumeTimeout: 2 * time.Minute}, Laminae: noLaminae{}, Log: p.log}
	s.pending = nil
	s.wake = make(chan struct{}, 1)
	first := auditSegment(1 << 20)
	al := allocationAt(t, node.Listener.Addr().String(), "laminae/audit")
	al.SetDateExpired(timestamppb.New(time.Now().Add(time.Hour)))
	s.headAlloc = al
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); p.uploads(ctx, s) }()
	defer func() { cancel(); <-done }()
	p.enqueue(s, first)
	for range 40 {
		p.enqueue(s, auditSegment(1<<20))
	}
	time.Sleep(5 * time.Second)
	require.LessOrEqual(t, p.heldBytes(), 2*p.cfg.Buffer, "held after 5s, with a budget of %d", p.cfg.Buffer)
}
