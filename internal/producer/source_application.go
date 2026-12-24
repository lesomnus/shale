package producer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/fmp4"
	catalog "github.com/lesomnus/shale/source"
	catalogcp "github.com/lesomnus/shale/source/cp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// currentEpoch is read by the synchronous live tee. Asynchronous helper work
// must retain this value in its own immutable tap and reject stale callbacks.
func (s *source) currentEpoch() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ticket.Epoch
}

func (p *Producer) applicationController(scope catalog.Scope) catalog.ApplyController {
	if p.cfg.ApplyController != nil {
		return p.cfg.ApplyController
	}
	return catalogcp.NewApplications(p.cp(), scope)
}

func (p *Producer) beginSourceAttempt(ctx context.Context, s *source) error {
	if s.catalogRevision.AssignmentID == "" {
		return nil
	}
	v := p.acceptedCatalog()
	current := false
	for _, spec := range v.Sources {
		if spec.SourceID == s.spec.SourceID && sameCapture(s, spec, v.Revision) {
			current = true
			break
		}
	}
	if !current || p.sourceByAlias(s.cfg.Alias) != s {
		return catalog.ErrStale
	}
	var intent [16]byte
	if _, err := rand.Read(intent[:]); err != nil {
		return catalog.ErrUnavailable
	}
	app := catalog.Application{Scope: v.Scope, Revision: v.Revision, BindingID: s.spec.BindingID, SourceID: s.spec.SourceID, SpecRevision: s.spec.Revision}
	s.mu.Lock()
	if s.pendingIntent == "" {
		s.pendingIntent = hex.EncodeToString(intent[:])
		s.pendingApplication = app
	}
	intentKey := s.pendingIntent
	app = s.pendingApplication
	s.mu.Unlock()
	ticket, err := p.applicationController(v.Scope).Begin(ctx, app, intentKey)
	if err != nil {
		if status.Code(err) == codes.Aborted {
			s.mu.Lock()
			if s.pendingIntent == intentKey {
				s.pendingIntent = ""
			}
			s.mu.Unlock()
		}
		return providerError(err)
	}
	if ticket.Application != app || ticket.Sequence < 1 || len(ticket.Epoch) != 32 {
		return catalog.ErrInvalid
	}
	if _, err := hex.DecodeString(ticket.Epoch); err != nil {
		return catalog.ErrInvalid
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if p.sourceByAlias(s.cfg.Alias) != s {
		return catalog.ErrStale
	}
	s.applicationMu.Lock()
	s.mu.Lock()
	s.ticket = ticket
	s.pendingIntent = ""
	s.usedCredential = nil
	s.proof = nil
	s.proofNotified = false
	s.acknowledged = false
	s.attemptEnded = false
	s.media = mediaWatch{}
	s.stopReason = ""
	s.secBytes = [60]int64{}
	s.secFrames = [60]int64{}
	s.lastTick = time.Time{}
	s.mu.Unlock()
	s.applicationMu.Unlock()
	// Refresh signed per-source grants. Relay outage never prevents archive
	// capture; reliable relay control waits for a matching authenticated grant.
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	if ra, err := api.NewProducerServiceClient(p.cp()).Relay(call, &api.ProducerRelayRequest{}); err == nil {
		p.relay.set(ra.GetRelay())
		p.relay.sourcesChanged()
	}
	cancel()
	p.relay.resetSource(mustId(s.row.GetId()), ticket.Epoch, false)
	return nil
}

func (p *Producer) sourceCredentialUsed(s *source, ref *camera.CredentialRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usedCredential = nil
	if ref != nil {
		s.usedCredential = &catalog.CredentialRef{Provider: ref.Provider, ID: ref.ID, Version: ref.Version, Purpose: string(ref.Purpose)}
	}
}

func (p *Producer) endSourceAttempt(ctx context.Context, s *source) {
	if s.catalogRevision.AssignmentID == "" {
		return
	}
	s.applicationMu.Lock()
	defer s.applicationMu.Unlock()
	s.mu.Lock()
	ticket := s.ticket
	reason := s.stopReason
	s.attemptEnded = true
	s.proof = nil
	s.mu.Unlock()
	if ticket.Epoch == "" {
		return
	}
	if reason == "" {
		reason = catalog.StopDisconnected
		if ctx.Err() != nil {
			reason = catalog.StopShutdown
		}
	}
	p.relay.resetSource(mustId(s.row.GetId()), ticket.Epoch, true)
	if p.cfg.ApplyObserver != nil {
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		p.cfg.ApplyObserver.Stopped(call, catalog.StoppedProof{ApplyTicket: ticket, Reason: reason})
	}
}

func (p *Producer) appliedProofs(ctx context.Context, s *source) {
	if s.catalogRevision.AssignmentID == "" {
		return
	}
	retry := time.NewTicker(2 * time.Second)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.proofWake:
		case <-retry.C:
		}
		if ctx.Err() != nil {
			return
		}
		if p.sourceByAlias(s.cfg.Alias) != s {
			continue
		}
		p.acknowledgeProof(ctx, s)
		if ctx.Err() != nil {
			return
		}
		p.reportMedia(ctx, s)
	}
}

func (p *Producer) acknowledgeProof(ctx context.Context, s *source) {
	s.applicationMu.Lock()
	s.mu.Lock()
	if s.proof == nil || s.attemptEnded || s.acknowledged {
		s.mu.Unlock()
		s.applicationMu.Unlock()
		return
	}
	proof := *s.proof
	if proof.UsedCredentialRef != nil {
		ref := *proof.UsedCredentialRef
		proof.UsedCredentialRef = &ref
	}
	notify := !s.proofNotified
	s.proofNotified = true
	s.mu.Unlock()
	if notify && p.cfg.ApplyObserver != nil {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		p.cfg.ApplyObserver.Applied(call, proof)
		cancel()
	}
	s.applicationMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	err := p.applicationController(proof.Scope).Acknowledge(ctx, proof)
	if err != nil {
		p.log.Warn("capture acknowledgment waiting", "source", s.cfg.Alias, "code", status.Code(err).String())
		return
	}
	s.mu.Lock()
	if s.ticket.Epoch == proof.Epoch && !s.attemptEnded {
		s.acknowledged = true
		select {
		case p.heartbeatWake <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}

const (
	// proofMinimum is the least video a proof is made of, and proofArrival
	// the least time over which it arrived.
	proofMinimum = 2 * time.Second
	proofArrival = 500 * time.Millisecond
	// proofWindow is the video after which the next keyframe closes the
	// window and opens another, whether or not the closed one conformed.
	proofWindow = 5 * time.Second
)

// captureProgress is one proof window: contiguous video that begins at an
// IDR. Nothing measured in one window is carried into the next.
type captureProgress struct {
	ticket                     catalog.ApplyTicket
	first, last                time.Time
	nextTick, lastKey          int64
	ticks, frames, bytes, keys int64
	keyInterval                time.Duration
	armed                      bool
}

// covers says the window holds at least d of video, over enough arrival time
// to be evidence.
func (w *captureProgress) covers(d time.Duration, timescale uint32) bool {
	return float64(w.ticks) >= d.Seconds()*float64(timescale) && w.last.Sub(w.first) >= proofArrival
}

// observeApplication consumes only this read loop's parsed video. It never
// reads a desired profile as observed dimensions or uses a previous loop's
// counters. Unknown/mismatched samples remain unacknowledged, and leave with
// their window: a capture that returns to its profile is proven by the media
// it returned with, however long it was off it.
func (p *Producer) observeApplication(s *source, progress *captureProgress, f *Frame, init *fmp4.Init) {
	if progress.ticket.Epoch == "" || init == nil || s.spec == nil {
		return
	}
	v := init.Video()
	if f.Kind == FramePrefix || v == nil || v.Timescale == 0 || !f.VideoValid {
		if f.Kind == FramePrefix {
			*progress = captureProgress{ticket: progress.ticket}
		}
		return
	}
	now := p.now()
	p.watchVideo(s, progress.ticket.Epoch, now)
	contiguous := progress.armed && f.Ticks == progress.nextTick
	if !contiguous && !f.IDR {
		return
	}
	if contiguous && f.IDR {
		gap := time.Duration(f.Ticks-progress.lastKey) * time.Second / time.Duration(v.Timescale)
		progress.keyInterval = max(progress.keyInterval, gap)
		if progress.covers(proofWindow, v.Timescale) {
			// This keyframe ends the window's last GOP, which may be the
			// only one whose length the window can tell.
			media := progress.media(v)
			p.proveApplication(s, progress, v, media)
			p.watchWindow(s, progress.ticket.Epoch, media)
			contiguous = false
		}
	}
	if !contiguous {
		*progress = captureProgress{ticket: progress.ticket, armed: true, first: now}
	}
	if f.IDR {
		progress.lastKey = f.Ticks
		progress.keys++
	}
	progress.nextTick = f.Ticks + f.VideoTicks
	progress.ticks += f.VideoTicks
	progress.frames += int64(f.Frames)
	progress.bytes += f.VideoBytes
	progress.last = now
	if progress.covers(proofMinimum, v.Timescale) {
		p.proveApplication(s, progress, v, progress.media(v))
	}
}

// media is what the window measured.
func (w *captureProgress) media(v *fmp4.Track) catalog.MediaProgress {
	seconds := float64(w.ticks) / float64(v.Timescale)
	codec := ""
	switch v.Entry {
	case "avc1", "avc3":
		codec = "h264"
	case "hvc1", "hev1":
		codec = "h265"
	}
	return catalog.MediaProgress{Codec: codec, Width: v.Width, Height: v.Height, FPS: float64(w.frames) / seconds, Bitrate: int64(float64(w.bytes) * 8 / seconds), FirstMediaAt: w.first, LastMediaAt: w.last, Frames: w.frames, Keyframes: w.keys, KeyframeInterval: w.keyInterval}
}

// proveApplication offers the window as the capture's proof if it conforms to
// the exact desired profile and the capture is still the current one.
func (p *Producer) proveApplication(s *source, progress *captureProgress, v *fmp4.Track, media catalog.MediaProgress) {
	if len(v.ParamSets()) == 0 || catalog.CheckMedia(s.spec.Profile, media) != nil {
		return
	}
	s.mu.Lock()
	if s.ticket.Epoch == progress.ticket.Epoch && !s.attemptEnded && !s.acknowledged {
		proof := catalog.AppliedProof{ApplyTicket: progress.ticket, Media: media, UsedCredentialRef: s.usedCredential}
		if proof.UsedCredentialRef != nil {
			ref := *proof.UsedCredentialRef
			proof.UsedCredentialRef = &ref
		}
		s.proof = &proof
		select {
		case s.proofWake <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}
