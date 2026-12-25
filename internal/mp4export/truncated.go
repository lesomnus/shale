package mp4export

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"

	"github.com/lesomnus/shale/internal/fmp4"
)

// scanBuffer is what one read of a truncated recording takes while planning.
const scanBuffer = 1 << 20

// readTruncated reads a recording cut short with its producer (§15). It has
// no index, so it is read through once for its key fragments, and for where
// and when its last whole fragment ends; what is after that is left out. The
// console does the same (`truncated` in ts/src/export.ts).
//
// A recording with no whole fragment, or that is no fragmented MP4, has
// nothing that plays. It is answered without keys and takes no part in the
// export: the recordings beside it are none the worse. Only a failure to
// read it is an error.
func readTruncated(ctx context.Context, s Source) (recording, error) {
	r := bufio.NewReaderSize(io.NewSectionReader(s.Reader, 0, s.Size), scanBuffer)
	var (
		off    int64
		init   []byte
		parsed *fmp4.Init
		m      recording
		track  uint32
		head   fmp4.KeyAt
		end    float64 // seconds of the session: where the last sample ends
	)
	// next is the box at off, whole; none where the bytes end inside it, or
	// are no box of at most limit.
	next := func(limit int64) (string, []byte, error) {
		hdr, err := r.Peek(int(min(16, s.Size-off)))
		if err != nil {
			return "", nil, err
		}
		if len(hdr) < 8 {
			return "", nil, nil
		}
		size, least := int64(binary.BigEndian.Uint32(hdr)), int64(8)
		if size == 1 && len(hdr) == 16 {
			size, least = int64(binary.BigEndian.Uint64(hdr[8:])), 16
		}
		if size < least || size > min(limit, s.Size-off) {
			return "", nil, nil
		}
		b := make([]byte, size)
		if _, err := io.ReadFull(r, b); err != nil {
			return "", nil, err
		}
		off += size
		return string(b[4:8]), b, nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return recording{}, err
		}
		at := off
		typ, b, err := next(fmp4.MaxBox)
		if err != nil {
			return recording{}, err
		}
		if b == nil {
			break
		}
		if typ != "moof" {
			if m.init == nil {
				if init = append(init, b...); len(init) > maxInit {
					return recording{}, nil
				}
			}
			continue
		}
		if m.init == nil {
			if parsed, err = fmp4.ParseInit(init); err != nil {
				return recording{}, nil
			}
			if m.have, track, err = tracks(init); err != nil {
				return recording{}, nil
			}
			m.init, m.timescale = init, m.have[track].timescale
		}
		if len(b) > maxMoof {
			break
		}
		info, err := readMoof(b, m.have)
		if err != nil {
			break
		}
		typ, data, err := next(fmp4.MaxBox)
		if err != nil {
			return recording{}, err
		}
		if typ != "mdat" {
			break
		}
		f, err := fmp4.ParseFragment(append(b, data...), parsed)
		if err != nil {
			break
		}
		k := fmp4.KeyAt{Offset: at}
		for _, t := range info.trafs {
			if t.track == track {
				k.Time = t.time
			}
			end = max(end, float64(t.time+t.duration)/float64(m.have[t.track].timescale))
		}
		if m.dataEnd == 0 {
			head = k
		}
		if f.Key(parsed) {
			m.keys = append(m.keys, k)
		}
		m.dataEnd = off
	}
	if m.dataEnd == 0 {
		return recording{}, nil
	}
	if len(m.keys) == 0 {
		m.keys = []fmp4.KeyAt{head}
	}
	m.seconds = end - float64(m.keys[0].Time)/float64(m.timescale)
	return m, nil
}
