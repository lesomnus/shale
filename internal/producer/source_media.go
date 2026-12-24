package producer

import (
	"context"
	"time"

	catalog "github.com/lesomnus/shale/source"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mediaWatch is the media health of one capture ticket, before and after it
// is applied (docs/producer-lifecycle.md, "Media health"). The read loop
// feeds it complete proof windows and decides from their times alone what is
// due; appliedProofs sends it. It never restarts, reconnects or otherwise
// touches the capture: a report is all that comes of a difference.
type mediaWatch struct {
	// first and video are the first and last video of the ticket, window the
	// end of its last complete window.
	first, video, window time.Time
	// media is that window's measurement, and fields what of the profile it
	// does not meet. since is when the run of windows that agree with it on
	// whether the media conforms began.
	media  catalog.MediaProgress
	fields []string
	since  time.Time

	logged   catalog.MediaState
	reported catalog.MediaState
	// next is when a report may be made again: a repeat, or a retry.
	next time.Time
	due  *catalog.MediaReport
	// dueAt is the time the due report was decided at.
	dueAt time.Time
}

// mediaPause is the silence after which the media is observed anew.
const mediaPause = 10 * time.Second

// state is what the media has been for at least settle, empty while it has not
// been anything for that long: a warm-up, a short deviation, or a stall.
func (w *mediaWatch) state(settle time.Duration, acknowledged bool) catalog.MediaState {
	from := w.window
	if from.IsZero() {
		from = w.first
	}
	switch {
	case w.video.Sub(from) >= settle:
		return catalog.MediaUnproven
	case w.window.IsZero() || w.window.Sub(w.since) < settle:
		return ""
	case len(w.fields) != 0:
		return catalog.MediaMismatch
	case !acknowledged:
		return catalog.MediaUnacknowledged
	}
	return catalog.MediaConforming
}

// watchVideo is told of every video frame of the ticket's read loop.
func (p *Producer) watchVideo(s *source, epoch string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ticket.Epoch != epoch || s.attemptEnded {
		return
	}
	w := &s.media
	if w.first.IsZero() || now.Sub(w.video) > mediaPause {
		// What was seen before a pause says nothing of what comes after it.
		w.first, w.window = now, time.Time{}
	}
	w.video = now
	state := w.state(p.cfg.MediaSettle, s.acknowledged)
	if state == "" {
		return
	}
	if state != w.logged {
		w.logged = state
		attrs := []any{"source", s.cfg.Alias, "state", string(state)}
		if state != catalog.MediaUnproven {
			want := s.spec.Profile
			attrs = append(attrs, "fields", w.fields,
				"fps", w.media.FPS, "want_fps", want.FPS, "bitrate", w.media.Bitrate, "max_bitrate", want.MaxBitrate,
				"width", w.media.Width, "want_width", want.Width, "height", w.media.Height, "want_height", want.Height,
				"keyframe_interval", w.media.KeyframeInterval, "want_keyframe_interval", want.KeyframeInterval)
		}
		if state == catalog.MediaConforming {
			p.log.Info("capture media health", attrs...)
		} else {
			p.log.Warn("capture media health", attrs...)
		}
	}
	// Conforming is said once a ticket, for the episode an earlier one may
	// have left open; what is wrong is said again while it lasts.
	if w.due != nil || now.Before(w.next) && state == w.reported || state == catalog.MediaConforming && w.reported == state {
		return
	}
	if w.reported == "" && now.Before(w.next) {
		return
	}
	report := catalog.MediaReport{ApplyTicket: s.ticket, State: state}
	if state != catalog.MediaUnproven {
		report.Media = w.media
	}
	w.due, w.dueAt = &report, now
	select {
	case s.proofWake <- struct{}{}:
	default:
	}
}

// watchWindow is told of every window its closing keyframe completed. Shorter
// evidence can prove a capture, but it does not say how a stream goes on.
func (p *Producer) watchWindow(s *source, epoch string, media catalog.MediaProgress) {
	fields, err := catalog.CompareMedia(s.spec.Profile, media)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ticket.Epoch != epoch || s.attemptEnded {
		return
	}
	w := &s.media
	if w.window.IsZero() || (len(fields) != 0) != (len(w.fields) != 0) {
		w.since = media.FirstMediaAt
	}
	w.media, w.fields, w.window = media, fields, media.LastMediaAt
}

// reportMedia sends the due report. The capture it is of may have ended by the
// time it is answered: the answer is then nobody's.
func (p *Producer) reportMedia(ctx context.Context, s *source) {
	s.mu.Lock()
	due, at := s.media.due, s.media.dueAt
	s.mu.Unlock()
	if due == nil {
		return
	}
	reporter, ok := p.applicationController(due.Scope).(catalog.MediaReporter)
	var err error
	if ok {
		err = reporter.ReportMedia(ctx, *due)
	}
	if err != nil && ctx.Err() == nil {
		p.log.Warn("capture media report waiting", "source", s.cfg.Alias, "code", status.Code(err).String())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ticket.Epoch != due.Epoch {
		return
	}
	w := &s.media
	w.due = nil
	switch {
	case err == nil:
		w.reported, w.next = due.State, at.Add(p.cfg.MediaRepeat)
	case status.Code(err) == codes.Unimplemented:
		// A CP older than this RPC.
		w.reported, w.next = "", at.Add(time.Hour)
	default:
		w.reported, w.next = "", at.Add(min(30*time.Second, p.cfg.MediaSettle))
	}
}
