package mp4export

import (
	"encoding/binary"
	"fmt"
	"time"
)

// Range is [From, To) of the wall clock.
type Range struct{ From, To time.Time }

// ChangedError is ErrChanged and where: each recording that begins with
// another configuration, and the parts of the range that each export as one
// file, in order.
type ChangedError struct {
	Changes []time.Time
	Parts   []Range
}

func (e *ChangedError) Error() string {
	s := fmt.Sprintf("%s at %s", ErrChanged, e.Changes[0].UTC().Format(time.RFC3339Nano))
	if n := len(e.Changes) - 1; n > 0 {
		s += fmt.Sprintf(" and %d more times", n)
	}
	return s
}

func (e *ChangedError) Unwrap() error { return ErrChanged }

// change is a recording whose configuration is not the one's before it: when
// it begins, and from when on a range holds nothing of what came before.
type change struct{ at, from time.Time }

func changed(changes []change, start, end time.Time) *ChangedError {
	e := &ChangedError{}
	from := start
	for _, c := range changes {
		e.Changes = append(e.Changes, c.at)
		if from.Before(c.at) {
			e.Parts = append(e.Parts, Range{From: from, To: c.at})
		}
		from = c.from
	}
	if from.Before(end) {
		e.Parts = append(e.Parts, Range{From: from, To: end})
	}
	return e
}

// sampleEntries is what a video track's `stsd` says of how its samples are
// decoded, to compare with another's: the box without what only describes the
// stream. That is `btrt`, the bitrate, and the frame rate an H.264 SPS states
// in its VUI (ISO/IEC 14496-10, E.2.1), which no slice is decoded by; samples
// are timed by the fragments. A camera set from 25 to 30 fps changes nothing
// else. What it cannot read it compares as it is.
//
// The console's export decides by the same rule (ts/src/config.ts); keep the
// two together.
func sampleEntries(stsd []byte) []byte {
	const fields = 78 // a VisualSampleEntry's, before its boxes
	if len(stsd) < 16 {
		return stsd
	}
	out := append([]byte(nil), stsd[8:16]...)
	add := func(typ string, b []byte) {
		out = append(out, typ...)
		out = binary.BigEndian.AppendUint32(out, uint32(len(b)))
		out = append(out, b...)
	}
	at := 16
	for _, entry := range walk(stsd, at, len(stsd)) {
		off := entry.Off + entry.Hdr + fields
		if off > entry.End {
			return stsd
		}
		add(entry.Type, stsd[entry.Off+entry.Hdr:off])
		for _, x := range walk(stsd, off, entry.End) {
			off = x.End
			b := stsd[x.Off+x.Hdr : x.End]
			switch x.Type {
			case "btrt":
				continue
			case "avcC":
				b = avcConfig(b)
			}
			add(x.Type, b)
		}
		if off != entry.End {
			return stsd
		}
		at = entry.End
	}
	if at != len(stsd) {
		return stsd
	}
	return out
}

// avcConfig is an `avcC` with each SPS as spsDecoding has it.
func avcConfig(b []byte) []byte {
	if len(b) < 6 {
		return b
	}
	out := append([]byte(nil), b[:6]...)
	at := 6
	for range b[5] & 31 {
		if at+2 > len(b) {
			return b
		}
		n := int(binary.BigEndian.Uint16(b[at:]))
		if at += 2; at+n > len(b) {
			return b
		}
		sps := spsDecoding(b[at : at+n])
		out = binary.BigEndian.AppendUint32(out, uint32(len(sps)))
		out = append(out, sps...)
		at += n
	}
	return append(out, b[at:]...)
}

// spsDecoding is an H.264 SPS's bits, one to a byte, without the VUI's timing
// info; the SPS itself where it has no VUI or does not read as one.
func spsDecoding(sps []byte) []byte {
	r := bitReader{}
	zeros := 0
	for _, x := range sps {
		if zeros >= 2 && x == 3 { // emulation prevention
			zeros = 0
			continue
		}
		if zeros++; x != 0 {
			zeros = 0
		}
		for i := 7; i >= 0; i-- {
			r.bits = append(r.bits, x>>i&1)
		}
	}
	// What follows the last 1, the stop bit, is padding.
	end := len(r.bits) - 1
	for end >= 0 && r.bits[end] == 0 {
		end--
	}
	if end < 0 {
		return sps
	}
	r.bits = r.bits[:end]

	r.u(8)
	profile := r.u(8)
	r.u(16)
	r.ue()
	switch profile {
	case 100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135:
		chroma := r.ue()
		if chroma == 3 {
			r.u(1)
		}
		r.ue()
		r.ue()
		r.u(1)
		if r.u(1) == 1 { // scaling matrices
			lists := 8
			if chroma == 3 {
				lists = 12
			}
			for i := range lists {
				if r.u(1) == 0 {
					continue
				}
				size := 16
				if i >= 6 {
					size = 64
				}
				for next, j := 8, 0; j < size && next != 0; j++ {
					next = (next + r.se() + 256) & 255
				}
			}
		}
	}
	r.ue()
	switch r.ue() { // pic_order_cnt_type
	case 0:
		r.ue()
	case 1:
		r.u(1)
		r.ue()
		r.ue()
		for n := r.ue(); n > 0 && !r.bad; n-- {
			r.ue()
		}
	}
	r.ue()
	r.u(1)
	r.ue()
	r.ue()
	if r.u(1) == 0 { // frame_mbs_only_flag
		r.u(1)
	}
	r.u(1)
	if r.u(1) == 1 { // cropping
		for range 4 {
			r.ue()
		}
	}
	if r.u(1) == 0 { // vui_parameters_present_flag
		return sps
	}
	if r.u(1) == 1 && r.u(8) == 255 { // aspect ratio
		r.u(32)
	}
	if r.u(1) == 1 { // overscan
		r.u(1)
	}
	if r.u(1) == 1 { // video signal type
		r.u(4)
		if r.u(1) == 1 {
			r.u(24)
		}
	}
	if r.u(1) == 1 { // chroma location
		r.ue()
		r.ue()
	}
	timing := r.at
	if r.u(1) == 1 {
		r.u(32)
		r.u(32)
		r.u(1)
	}
	if r.bad {
		return sps
	}
	out := append([]byte(nil), r.bits[:timing]...)
	return append(out, r.bits[r.at:]...)
}

// bitReader reads bits held one to a byte; bad is a read past their end.
type bitReader struct {
	bits []byte
	at   int
	bad  bool
}

func (r *bitReader) u(n int) int {
	if r.at+n > len(r.bits) {
		r.at, r.bad = len(r.bits), true
		return 0
	}
	v := 0
	for _, x := range r.bits[r.at : r.at+n] {
		v = v<<1 | int(x)
	}
	r.at += n
	return v
}

// ue is an Exp-Golomb code.
func (r *bitReader) ue() int {
	n := 0
	for r.u(1) == 0 {
		if n++; r.bad || n > 32 {
			r.bad = true
			return 0
		}
	}
	return 1<<n - 1 + r.u(n)
}

func (r *bitReader) se() int {
	v := r.ue()
	if v&1 == 1 {
		return (v + 1) / 2
	}
	return -v / 2
}
