package storage

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/h3"
	"github.com/lesomnus/shale/internal/token"
)

// Requests that arrive together for one key, each with a body that stalls,
// and then one that has it all: the newest is not kept waiting for any older
// one's idle timeout (§12.2), whether that one was reading, opening the file
// or still waiting its turn, and the older ones end with it.
func TestPutTakeoverUnderContention(t *testing.T) {
	hn := serveH3(t, Config{}, nil)
	_, c := hn.client(t, h3.Off)
	const n = 16
	for round := range 5 {
		key := "laminae/takeover/" + string(rune('a'+round))
		tok := hn.sign(key, api.TokenOp_TOKEN_OP_PUT, 120)
		ended := make(chan int, n)
		var pipes []*io.PipeWriter
		for range n {
			pr, pw := io.Pipe()
			pipes = append(pipes, pw)
			go pw.Write(make([]byte, 100)) // below a block: the offset stays 0
			go func() {
				req, _ := http.NewRequest(http.MethodPut, "https://"+hn.addr+"/"+key, pr)
				req.Header.Set("Authorization", token.Scheme+" "+tok)
				req.Header.Set(HdrUploadOffset, "0")
				resp, err := c.Do(req)
				if err != nil {
					ended <- 0
					return
				}
				resp.Body.Close()
				ended <- resp.StatusCode
			}()
		}
		time.Sleep(50 * time.Millisecond) // most are at the node, at whatever point

		body := make([]byte, 3000) // below a block as well, however it is cut
		put := func() (int, error) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPut, "https://"+hn.addr+"/"+key, bytes.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Authorization", token.Scheme+" "+tok)
			req.Header.Set(HdrUploadOffset, "0")
			resp, err := c.Do(req)
			if err != nil {
				return 0, err
			}
			resp.Body.Close()

			return resp.StatusCode, nil
		}
		// On a slow machine some of the others arrive after this one and
		// take the key from it: it is answered 503, or waits behind them.
		// Asking again makes it the newest. Were it to wait for the older
		// ones, a few tries would not get past all of them.
		var code int
		waited := 0
		for code != http.StatusCreated && code != http.StatusOK {
			var err error
			code, err = put()
			if err != nil {
				waited++
				require.Less(t, waited, 3, "the newest request waits for older ones: %v", err)
				continue
			}
			require.Contains(t, []int{http.StatusCreated, http.StatusOK, http.StatusServiceUnavailable}, code)
		}

		deadline := time.After(20 * time.Second)
		for i := range n {
			select {
			case code := <-ended:
				// Interrupted, or told that the lamina is complete by now.
				require.Contains(t, []int{http.StatusServiceUnavailable, http.StatusOK}, code)
			case <-deadline:
				t.Fatalf("%d of %d older requests ended", i, n)
			}
		}
		for _, pw := range pipes {
			pw.Close()
		}
	}
}

// deadlineRecorder is a connection whose read deadline is observed: past
// closes once it is set to now.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	once sync.Once
	past chan struct{}
}

func (w *deadlineRecorder) SetReadDeadline(t time.Time) error {
	if !t.After(time.Now()) {
		w.once.Do(func() { close(w.past) })
	}

	return nil
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// A request superseded between two reads stays superseded: arming the idle
// timeout for the next read does not undo it.
func TestPutTakeoverBetweenReads(t *testing.T) {
	tn := newTimedNode(t)
	key := "laminae/takeover/between"
	tok := tn.sign(key, api.TokenOp_TOKEN_OP_PUT)
	hdr := map[string]string{HdrUploadOffset: "0", HdrUploadComplete: "?1"}
	body := bytes.Repeat([]byte{0x42}, 10_000)

	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), past: make(chan struct{})}
	newer := make(chan *httptest.ResponseRecorder, 1)
	reads := 0
	req := httptest.NewRequest(http.MethodPut, "http://node/"+key, readerFunc(func(p []byte) (int, error) {
		reads++
		if reads > 1 {
			return 0, io.EOF
		}
		go func() { newer <- tn.do(http.MethodPut, "/"+key, tok, hdr, body) }()
		select {
		case <-w.past:
		case <-time.After(10 * time.Second):
			t.Error("the newer request did not end the older one")
		}

		return copy(p, "older"), nil
	}))
	req.Header.Set("Authorization", token.Scheme+" "+tok)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	tn.n.dp.ServeHTTP(w, req)

	require.Equal(t, 1, reads, "it read on after it was superseded")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, "?0", w.Header().Get(HdrUploadComplete))
	require.Equal(t, "0", w.Header().Get(HdrUploadOffset))
	require.Equal(t, http.StatusCreated, (<-newer).Code)
}
