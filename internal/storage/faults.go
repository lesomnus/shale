package storage

import (
	"context"
	"errors"
	"net/http"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// What a failed operation on a sink says, and of whom (§13, §27). Three
// kinds are told apart, because each has another answer:
//
//   - the device failed: it is counted, which is what quarantine works from,
//     and the producer goes elsewhere at once;
//   - there is no room: nobody's failure, and the producer goes elsewhere at
//     once;
//   - anything else (no descriptors left, a permission): the node's trouble,
//     which says nothing about the device nor about the file.

// deviceErrnos are what the block layer and the filesystems over it answer
// for a device that failed: EIO above all, and with O_DIRECT the block layer's
// own (ENODATA is an unrecovered medium error there). EROFS is a filesystem
// that went read-only on an error, EUCLEAN and EBADMSG are its metadata
// failing a check.
var deviceErrnos = []syscall.Errno{
	syscall.EIO, syscall.ENXIO, syscall.ENODEV, syscall.ENODATA, syscall.EREMOTEIO,
	syscall.EILSEQ, syscall.ENOLINK, syscall.ETIMEDOUT, syscall.EROFS, syscall.EUCLEAN,
	syscall.EBADMSG, syscall.ENOMEDIUM, syscall.ESHUTDOWN,
}

// deviceFailed says whether an operation on a sink's files failed because of
// the device. It is not for an error of a connection, which has some of the
// same numbers.
func deviceFailed(err error) bool {
	var no syscall.Errno
	if !errors.As(err, &no) {
		return false
	}
	for _, v := range deviceErrnos {
		if no == v {
			return true
		}
	}

	return false
}

func noSpace(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// ioOp is what a sink was asked to do when its device failed.
type ioOp string

const (
	opRead  ioOp = "read"
	opWrite ioOp = "write"
)

// localExclusion bounds how long an I/O error keeps new uploads off a device
// while the CP has not said what it makes of it (§27).
const localExclusion = 5 * time.Minute

// failed counts an error of the sink's device, and says whether err was one.
// The next heartbeat carries the count; until the CP has answered it, no sink
// on the device takes a new upload.
func (n *Node) failed(s *Sink, op ioOp, err error) bool {
	if !deviceFailed(err) {
		return false
	}
	s.ioErrors.Add(1)
	if op == opWrite {
		s.failedWrites.Add(1)
	}
	s.exclude()
	for _, o := range n.sinks {
		if o != s && o.DeviceId == s.DeviceId {
			o.exclude()
		}
	}
	n.m.ioErrors.Add(context.Background(), 1, metric.WithAttributes(attribute.String("sink", s.Id.String()), attribute.String("op", string(op))))
	n.log.Warn("device error", "sink", s.Id.String(), "device", s.DeviceId, "op", string(op), "err", err.Error())

	return true
}

// StatusElsewhere answers an upload this sink cannot take and will not be able
// to on a retry, or not soon: no room, a device error, a sink that is not
// there, one that takes no writes now (§13). It is
// a 4xx, which a producer of any version takes as final for the candidate and
// goes to the next one at once; every 5xx has it try the same node again until
// `resume_timeout`.
const StatusElsewhere = http.StatusGone

// elsewhere refuses an upload for good, with the reason the metric has.
func (d *DataPlane) elsewhere(w http.ResponseWriter, sink *Sink, key, reason string, why error) {
	d.node.m.refused.Add(context.Background(), 1, reasonAttr(reason))
	d.log.Info("refused: the upload is to go elsewhere", "sink", sink.Id.String(), "key", key, "reason", reason, "why", why.Error())
	setBool(w.Header(), HdrUploadComplete, false)
	http.Error(w, "store it elsewhere: "+why.Error(), StatusElsewhere)
}

// putFailed answers a PUT an operation on the sink failed under. offset is
// where the upload stands on the device, or -1 when it is not known.
func (d *DataPlane) putFailed(w http.ResponseWriter, sink *Sink, key string, op ioOp, offset int64, err error) {
	switch {
	case errors.Is(err, errSinkGone):
		d.elsewhere(w, sink, key, "sink_gone", err)
	case errors.Is(err, errSpoiled):
		d.elsewhere(w, sink, key, "io_error", err)
	case d.node.failed(sink, op, err):
		d.elsewhere(w, sink, key, "io_error", err)
	case noSpace(err):
		d.elsewhere(w, sink, key, "no_space", err)
	case offset >= 0:
		d.interrupted(w, offset, err)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// unreadable answers a request for a file that could not be read for another
// reason than the file being gone: it may be there, so it is unavailable and
// not missing (§14).
func (d *DataPlane) unreadable(w http.ResponseWriter, sink *Sink, key string, err error) {
	if !d.node.failed(sink, opRead, err) {
		d.log.Warn("read", "sink", sink.Id.String(), "key", key, "err", err.Error())
	}
	w.Header().Set(HdrRetryAfter, "10")
	http.Error(w, "the file cannot be read now: "+err.Error(), http.StatusServiceUnavailable)
}
