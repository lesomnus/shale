package cameratest

import (
	"bytes"
	"strconv"
	"time"
)

// stampMark is the UUID of the SEI message a stamped frame carries, followed
// by the time in hexadecimal: no byte of either is zero, so neither needs
// emulation prevention.
const stampMark = "shale-test-stamp"

// stamped is an access unit with an SEI message (user data unregistered)
// before its first slice that says when it left the camera. A decoder, and
// everything between the camera and one, passes it over.
func stamped(unit [][]byte, at time.Time) [][]byte {
	body := stampMark + strconv.FormatInt(at.UnixNano(), 16)
	sei := append([]byte{6, 5, byte(len(body))}, body...)
	sei = append(sei, 0x80)
	out := make([][]byte, 0, len(unit)+1)
	for i, nal := range unit {
		if kind := nal[0] & 31; kind >= 1 && kind <= 5 {
			return append(append(append(out, unit[:i]...), sei), unit[i:]...)
		}
	}
	return unit
}

// Stamped is when the frame in an access unit, or in one of its NAL units,
// left the camera (RTSPOptions.Stamp).
func Stamped(b []byte) (time.Time, bool) {
	i := bytes.Index(b, []byte(stampMark))
	if i < 0 {
		return time.Time{}, false
	}
	b = b[i+len(stampMark):]
	end := bytes.IndexByte(b, 0x80)
	if end < 0 {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(string(b[:end]), 16, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, n), true
}
