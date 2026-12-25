package satellite

import (
	"bytes"
	"io"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/upload"
)

// Reproductions of the v0.1.0 data-path audit. Each states what should hold
// and fails today, so they run only under SHALE_AUDIT_REPRO=1.
func auditRepro(t *testing.T, finding string) {
	t.Helper()
	if os.Getenv("SHALE_AUDIT_REPRO") == "" {
		t.Skip("repro for audit finding " + finding)
	}
}

// A segment held under `retain: accepted` has one writer, as a key at a node
// has (§12.2). A producer whose connection broke asks where the satellite
// stands and sends the rest from there, while the old request's bytes are
// still on their way in. Today take checks the offset once, when a request
// begins, and appends whatever comes after: the segment has bytes twice.
func TestAuditHeldSegmentHasOneWriter(t *testing.T) {
	auditRepro(t, "satellite-two-writers")
	p := &Proxy{retained: newRetained(64<<20, 0)}
	h := newHeld(pdid.New(9), pdid.New(DomProducer), "k", api.Handoff_builder{}.Build(), 64<<20, time.Now())
	h.charged = 32 << 20
	put := func(off int, body io.Reader) *httptest.ResponseRecorder {
		r := httptest.NewRequest("PUT", "/k", body)
		r.Header.Set("Upload-Offset", strconv.Itoa(off))
		r.Header.Set("Upload-Complete", "?0")
		w := httptest.NewRecorder()
		p.take(w, r, h, nil)

		return w
	}
	want := make([]byte, 300)
	for i := range want {
		want[i] = byte(i)
	}

	// The old connection: a hundred bytes in, the rest on its way.
	pr, pw := io.Pipe()
	old := make(chan struct{})
	go func() { defer close(old); put(0, pr) }()
	pw.Write(want[:100])
	require.Eventually(t, func() bool { return h.Len() == 100 }, 5*time.Second, time.Millisecond)
	// The new one goes on from where the satellite says it stands.
	w := put(100, bytes.NewReader(want[100:]))
	t.Logf("the new request: %d, %s accepted", w.Code, w.Header().Get(upload.HdrAccepted))
	// What the old one still had arrives.
	pw.Write(want[100:150])
	pw.Close()
	<-old

	h.close(time.Now())
	got, err := io.ReadAll(h.ReaderFrom(0))
	require.NoError(t, err)
	require.Equal(t, len(want), len(got), "the satellite delivers bytes twice")
	require.Equal(t, want, got)
}
