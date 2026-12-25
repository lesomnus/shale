package storage

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lesomnus/payday/pdid"
	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

// fakeChunks is a file the chunk reader reads through read: it records
// every device read, where the reader stood when it asked, and can fail
// chosen ones.
type fakeChunks struct {
	data []byte
	cr   *chunkReader

	mu    sync.Mutex
	calls []fakeCall
	fail  map[int64]int // offset: how many reads there fail first
	took  time.Duration // what every read says it took
}

type fakeCall struct {
	off int64
	n   int
	pos int64
}

func newFakeChunks(size, chunk, ahead int) *fakeChunks {
	f := &fakeChunks{data: make([]byte, size), fail: map[int64]int{}, took: time.Millisecond}
	for i := range f.data {
		f.data[i] = byte(i*13 + i>>10)
	}
	f.cr = &chunkReader{size: int64(size), chunk: chunk, ahead: ahead, ctx: context.Background()}
	reader := f.cr
	f.cr.read = func(_ context.Context, off int64, b []byte) (int, time.Duration, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		// Where the reader stood, only without reads ahead: then every read
		// is made by Read itself, on the reader's goroutine.
		var pos int64
		if reader.ahead == 0 {
			pos = reader.pos
		}
		f.calls = append(f.calls, fakeCall{off: off, n: len(b), pos: pos})
		if f.fail[off] > 0 {
			f.fail[off]--
			return 0, 0, ErrBacklog
		}
		n := copy(b, f.data[min(off, int64(len(f.data))):])
		return n, f.took, nil
	}
	return f
}

func (f *fakeChunks) offsets() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []int64
	for _, c := range f.calls {
		out = append(out, c.off)
	}
	return out
}

func (f *fakeChunks) waitCalls(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(f.offsets()) >= n }, 2*time.Second, time.Millisecond)
}

// Without reads ahead, a chunk is read only when the response reaches it,
// in chunk-sized aligned reads, as before read_ahead existed.
func TestChunkReaderWithoutReadAheadReadsOnDemand(t *testing.T) {
	const chunk = 4 * Align
	f := newFakeChunks(5*chunk+1000, chunk, 0)
	got := new(bytes.Buffer)
	buf := make([]byte, 1000)
	for {
		n, err := f.cr.Read(buf)
		got.Write(buf[:n])
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
	}
	require.Equal(t, f.data, got.Bytes())
	require.Equal(t, []int64{0, chunk, 2 * chunk, 3 * chunk, 4 * chunk, 5 * chunk}, f.offsets())
	for i, c := range f.calls {
		require.Equal(t, c.off, c.pos, "read %d ran ahead of the response", i)
		want := chunk
		if i == 5 {
			want = Align // the 1000-byte tail, aligned up
		}
		require.Equal(t, want, c.n)
	}
	f.cr.wait()
	require.Equal(t, 6*time.Millisecond, f.cr.stall, "the response waited on each read")
}

// With reads ahead, the next chunks are being read while one is sent,
// each once, and none past the file.
func TestChunkReaderReadsAhead(t *testing.T) {
	const chunk = 4 * Align
	f := newFakeChunks(5*chunk+1000, chunk, 2)
	// Far longer than any wait for the reads ahead here, however loaded the
	// machine is: they end at once, and only a read the response makes itself
	// adds it to the stall.
	f.took = time.Hour
	one := make([]byte, 1)
	_, err := f.cr.Read(one)
	require.NoError(t, err)
	f.waitCalls(t, 3)
	require.ElementsMatch(t, []int64{0, chunk, 2 * chunk}, f.offsets())

	rest, err := io.ReadAll(f.cr)
	require.NoError(t, err)
	require.Equal(t, f.data, append(one, rest...))
	f.cr.wait()
	require.ElementsMatch(t, []int64{0, chunk, 2 * chunk, 3 * chunk, 4 * chunk, 5 * chunk}, f.offsets())
	require.GreaterOrEqual(t, f.cr.stall, time.Hour, "the first read is the response's")
	require.Less(t, f.cr.stall, 2*time.Hour, "and the only one")
}

// A requested range bounds the reads ahead too.
func TestChunkReaderReadAheadStopsAtTheRange(t *testing.T) {
	const chunk = 4 * Align
	f := newFakeChunks(5*chunk+1000, chunk, 4)
	f.cr.limit = 2*chunk + 2*Align
	_, err := f.cr.Seek(Align, io.SeekStart)
	require.NoError(t, err)
	got := make([]byte, f.cr.limit-Align)
	_, err = io.ReadFull(f.cr, got)
	require.NoError(t, err)
	require.Equal(t, f.data[Align:f.cr.limit], got)
	f.cr.wait()
	// Reads start where the response stands, aligned to the device block.
	require.ElementsMatch(t, []int64{Align, Align + chunk, Align + 2*chunk}, f.offsets())
	for _, c := range f.calls {
		if c.off == Align+2*chunk {
			require.Equal(t, Align, c.n, "the last read stops at the range, aligned up")
		}
	}
}

// A read ahead that failed, at a full queue say, is read again when the
// response reaches it; the response does not fail.
func TestChunkReaderRetriesAFailedReadAhead(t *testing.T) {
	const chunk = 4 * Align
	f := newFakeChunks(3*chunk, chunk, 1)
	f.fail[chunk] = 1
	got, err := io.ReadAll(f.cr)
	require.NoError(t, err)
	require.Equal(t, f.data, got)
	f.cr.wait()
	require.Equal(t, []int64{0, chunk, chunk, 2 * chunk}, f.offsets())
}

// A seek elsewhere forgets the reads ahead and reads where it landed.
func TestChunkReaderSeekDropsReadsAhead(t *testing.T) {
	const chunk = 4 * Align
	f := newFakeChunks(6*chunk, chunk, 2)
	_, err := f.cr.Read(make([]byte, 1))
	require.NoError(t, err)
	f.waitCalls(t, 3)
	_, err = f.cr.Seek(4*chunk+10, io.SeekStart)
	require.NoError(t, err)
	got := make([]byte, 100)
	_, err = io.ReadFull(f.cr, got)
	require.NoError(t, err)
	require.Equal(t, f.data[4*chunk+10:4*chunk+110], got)
	f.cr.wait()
	offs := f.offsets()
	require.Equal(t, int64(4*chunk), offs[3], "the landing chunk is read at once")
	require.ElementsMatch(t, []int64{5 * chunk}, offs[4:], "then read ahead from there")
}

// Over HTTP, reads ahead answer the same bytes for whole and ranged
// reads, and a read's time splits into its stall on the device and the
// rest, sending.
func TestReadAheadOverHTTP(t *testing.T) {
	tn := newTimedNode(t)
	tn.n.dp.limits.ReadChunk = 64 << 10
	tn.n.sinks[0].ReadAhead = 2
	key := fmt.Sprintf("laminae/2026/12/06/12/%s", pdid.New(pdid.Domain(9)).String())
	body := make([]byte, 1<<20+123)
	for i := range body {
		body[i] = byte(i*7 + i>>12)
	}
	put := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, body)
	require.Less(t, put.Code, 300, put.Body.String())
	get := tn.sign(key, api.TokenOp_TOKEN_OP_GET)

	got := tn.do(http.MethodGet, "/"+key, get, nil, nil)
	require.Equal(t, http.StatusOK, got.Code)
	require.Equal(t, body, got.Body.Bytes())
	for _, c := range []struct {
		rng      string
		from, to int
	}{
		{"bytes=0-1048575", 0, 1 << 20},
		{"bytes=70000-200000", 70000, 200001},
		{"bytes=-100", len(body) - 100, len(body)},
	} {
		got := tn.do(http.MethodGet, "/"+key, get, map[string]string{"Range": c.rng}, nil)
		require.Equal(t, http.StatusPartialContent, got.Code, c.rng)
		require.Equal(t, body[c.from:c.to], got.Body.Bytes(), c.rng)
	}

	hist, sums := tn.collect(t)
	require.Equal(t, uint64(4), hist["shale.node.read_stall_ms"].Count)
	require.InDelta(t, hist["shale.node.read_latency_ms"].Sum, hist["shale.node.read_stall_ms"].Sum+hist["shale.node.read_send_ms"].Sum, 0.05)
	require.Equal(t, int64(len(body)+1<<20+130001+100), sums["shale.node.read_sent_bytes"])
	// Reads ahead stop at each range's end: what came off the device is
	// what was sent, up to alignment.
	require.LessOrEqual(t, sums["shale.node.read_device_bytes"], sums["shale.node.read_sent_bytes"]+8*Align)
}

func TestSinkReadSettings(t *testing.T) {
	dir := t.TempDir()
	for _, c := range []SinkConfig{{ReadAhead: -1}, {ReadAhead: MaxReadAhead + 1}, {DeviceWorkers: -1}, {DeviceWorkers: MaxDeviceWorkers + 1}} {
		c.Path, c.Device = dir+"/bad", "disk-bad"
		_, err := OpenSink(c, DefaultWatermarks)
		require.Error(t, err, "%+v", c)
	}
	s, err := OpenSink(SinkConfig{Path: dir + "/plain", Device: "disk-a"}, DefaultWatermarks)
	require.NoError(t, err)
	require.Equal(t, 0, s.ReadAhead)
	require.Equal(t, 1, s.DeviceWorkers, "one at a time unless declared")

	pool := func(name string, workers int) *Sink {
		s, err := OpenSink(SinkConfig{Path: dir + "/" + name, Device: "zfs:pool", DeviceWorkers: workers, ReadAhead: 1}, DefaultWatermarks)
		require.NoError(t, err)
		return s
	}
	require.NoError(t, agreeOnWorkers([]*Sink{s, pool("a", 4), pool("b", 4)}))
	require.Error(t, agreeOnWorkers([]*Sink{pool("c", 4), pool("d", 2)}), "the device's workers are not a sink's")
	require.Error(t, agreeOnWorkers([]*Sink{pool("e", 4), pool("f", 0)}), "an unset one is one worker")
}

// A GET says how many reads the sink's device runs at once: one by
// default, so a reader of many ranges keeps one ahead, as for a disk.
func TestGetSaysTheReadConcurrency(t *testing.T) {
	tn := newTimedNode(t)
	key := fmt.Sprintf("laminae/2026/12/06/13/%s", pdid.New(pdid.Domain(9)).String())
	put := tn.do(http.MethodPut, "/"+key, tn.sign(key, api.TokenOp_TOKEN_OP_PUT), map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}, bytes.Repeat([]byte{1}, 8192))
	require.Less(t, put.Code, 300, put.Body.String())
	get := tn.sign(key, api.TokenOp_TOKEN_OP_GET)
	got := tn.do(http.MethodGet, "/"+key, get, map[string]string{"Range": "bytes=0-99"}, nil)
	require.Equal(t, http.StatusPartialContent, got.Code)
	require.Equal(t, "1", got.Header().Get(HdrReadConcurrency))
	tn.n.sinks[0].DeviceWorkers = 4
	got = tn.do(http.MethodGet, "/"+key, get, nil, nil)
	require.Equal(t, http.StatusOK, got.Code)
	require.Equal(t, "4", got.Header().Get(HdrReadConcurrency))
}
