package camera

import (
	"errors"
	"slices"
	"strings"
)

// Why a media check refused a stream. Each is an outcome of measuring the
// camera's own media, never of failing to reach or authenticate it.
var (
	ErrMediaMismatch   = errors.New("media does not match requested profile")
	ErrMediaIncomplete = errors.New("media qualification ended before a complete observation")
	ErrMediaDecode     = errors.New("media could not be independently decoded")
)

// MediaDifference is one setting whose measured value is not the expected one.
// Field is a Preset field name; both values are normalized facts and never
// carry an address, a credential or a tool's output.
type MediaDifference struct {
	Field    string
	Expected string
	Measured string
}

// MediaMismatchError is an ErrMediaMismatch that says what differed.
type MediaMismatchError struct{ Differences []MediaDifference }

func (e *MediaMismatchError) Error() string {
	var b strings.Builder
	b.WriteString(ErrMediaMismatch.Error())
	for i, d := range e.Differences {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString(", ")
		}
		b.WriteString(d.Field + " measured " + d.Measured + " for " + d.Expected)
	}
	return b.String()
}

func (e *MediaMismatchError) Is(target error) bool { return target == ErrMediaMismatch }

// RatesOnly says whether every difference is a rate above what the camera
// accepted and read back: a frame rate, a bitrate over its ceiling or a longer
// keyframe interval, which another setting may bring down. Another codec or
// resolution than the one read back means the stream is not what the camera
// says it is, which no other setting explains.
func (e *MediaMismatchError) RatesOnly() bool {
	return len(e.Differences) > 0 && !slices.ContainsFunc(e.Differences, func(d MediaDifference) bool {
		return d.Field != PresetFieldFPS && d.Field != PresetFieldBitrate && d.Field != PresetFieldGOP
	})
}
