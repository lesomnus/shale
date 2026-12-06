package exporthttp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lesomnus/shale/internal/mp4export"
)

// maxRangeBytes bounds one Storage request, as large as one media read.
const maxRangeBytes = mp4export.MediaChunk

// readConcurrencyHeader is the Storage Node's answer of how many reads its
// device runs at once (storage.HdrReadConcurrency).
const readConcurrencyHeader = "Shale-Read-Concurrency"

// remoteReader fetches only bounded byte ranges. It never retains an entire
// recording and renews only this admitted lamina after a token has expired.
// Its reads may run at once; a renewal is made once for those that need it.
type remoteReader struct {
	ctx       context.Context
	client    *http.Client
	recording Recording
	allowHTTP bool
	mu        sync.Mutex
	url       string
	// concurrency is what the Storage Node last said of the device: how
	// many reads it runs at once; zero until it says.
	concurrency atomic.Int32
}

// ReadConcurrency is how many reads the recording's Storage Node said its
// device runs at once (mp4export.ReadConcurrency), zero until it said.
func (r *remoteReader) ReadConcurrency() int { return int(r.concurrency.Load()) }

func endpoint(raw string, allowHTTP bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && !(allowHTTP && u.Scheme == "http")) {
		return &storageError{"invalid endpoint"}
	}
	return nil
}

func newRemoteReader(ctx context.Context, client *http.Client, recording Recording, allowHTTP bool) (*remoteReader, error) {
	if recording.Size <= 0 {
		return nil, &storageError{"invalid recording size"}
	}
	if err := endpoint(recording.URL, allowHTTP); err != nil {
		return nil, err
	}
	return &remoteReader{ctx: ctx, client: client, recording: recording, allowHTTP: allowHTTP, url: recording.URL}, nil
}

func (r *remoteReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, &storageError{"negative offset"}
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.recording.Size {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && off+int64(n) < r.recording.Size {
		if err := r.ctx.Err(); err != nil {
			return n, err
		}
		length := min(int64(len(p)-n), min(maxRangeBytes, r.recording.Size-off-int64(n)))
		if err := r.read(p[n:n+int(length)], off+int64(n)); err != nil {
			return n, err
		}
		n += int(length)
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *remoteReader) read(p []byte, off int64) error {
	r.mu.Lock()
	target := r.url
	r.mu.Unlock()
	for retry := 0; retry < 2; retry++ {
		ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			cancel()
			return &storageError{"invalid request"}
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+int64(len(p))-1))
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := r.client.Do(req)
		if err != nil {
			cancel()
			return &storageError{"range request failed"}
		}
		if retry == 0 && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && r.recording.Refresh != nil {
			resp.Body.Close()
			cancel()
			if err := r.renew(target); err != nil {
				return err
			}
			r.mu.Lock()
			target = r.url
			r.mu.Unlock()
			continue
		}
		want := fmt.Sprintf("bytes %d-%d/%d", off, off+int64(len(p))-1, r.recording.Size)
		if resp.StatusCode != http.StatusPartialContent || resp.Header.Get("Content-Range") != want || (resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
			resp.Body.Close()
			cancel()
			return &storageError{"invalid byte range response"}
		}
		if v, err := strconv.Atoi(resp.Header.Get(readConcurrencyHeader)); err == nil && v > 0 {
			r.concurrency.Store(int32(min(v, 1024)))
		}
		_, err = io.ReadFull(resp.Body, p)
		if err == nil {
			var extra [1]byte
			n, e := resp.Body.Read(extra[:])
			if n != 0 || e != io.EOF {
				err = io.ErrUnexpectedEOF
			}
		}
		resp.Body.Close()
		cancel()
		if err != nil {
			return &storageError{"incomplete byte range"}
		}
		return nil
	}
	return &storageError{"cannot renew recording access"}
}

// renew replaces a refused URL with a fresh one, unless a read running at
// the same time already did.
func (r *remoteReader) renew(refused string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.url != refused {
		return nil
	}
	fresh, err := r.recording.Refresh(r.ctx)
	if err != nil {
		return &storageError{"credential renewal failed"}
	}
	if err := endpoint(fresh, r.allowHTTP); err != nil {
		return err
	}
	r.url = fresh
	return nil
}
