package satellite

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lesomnus/payday/pdid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/internal/upload"
)

// `retain: accepted` (§41.9): store and forward. A producer that asks for
// it (Shale-Retain) sends the allocation with its first request
// (Shale-Handoff); the satellite checks every candidate's token, has the
// CP record it as the lamina's holder, and takes the bytes into its
// retained pool, answering each request with the offset below which it
// holds them (Shale-Accepted): 204 while more is to come, 202 once it
// holds the whole segment. The producer lets those bytes go. The satellite
// delivers the segment itself, with the upload client a producer runs:
// the candidates in order, resuming on 409 and 503, Reallocate when they
// run out, the token renewed while it lasts, each failure reported, all
// of it in the producer's name.
//
// What it will not take it passes through, as under `committed`: the
// node's own answer, marked Shale-Pass with the reason, so the producer
// keeps its bytes. It never writes accepted bytes to disk, and never
// evicts them: a segment leaves the pool delivered or given up.
//
// A segment has one writer, its latest request (held), and leaves
// Proxy.held in one of two ways: let go, once what became of it is reported,
// or delivered and then unasked for by its producer for a while, during
// which the producer that missed the answer is still told it was taken.

// acceptedRetryAfter is the Retry-After of a request whose bytes the pool
// has no room for, in seconds: segments leave it as they are delivered.
const acceptedRetryAfter = "5"

// minReserve is the least a segment reserves: a part of a live upload.
const minReserve = 1 << 20

// heldMap is the segments the satellite holds, by lamina.
func (p *Proxy) heldOf(lamina pdid.Id) *held {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()

	return p.held[lamina]
}

// accepted serves a request under `retain: accepted`. It answers false to
// pass the request through to the node as under `committed`, with the
// reason set in Shale-Pass; and, when it served the request, whether it
// read the body to its end. live, when not nil, is handed the bytes the
// satellite takes, as they come (§41.8): the relay is fed from what the
// producer sends, not from what the satellite later delivers.
func (p *Proxy) accepted(w http.ResponseWriter, r *http.Request, caller pdid.Id, c *api.TokenClaims, key string, live *tap) (bool, bool) {
	lamina, err := pdid.From(c.GetRecord().GetLaminaId())
	if err != nil {
		w.Header().Set(upload.HdrPass, upload.PassUnrecorded)
		return false, false
	}
	if r.Method == http.MethodHead {
		return p.headHeld(w, caller, lamina), false
	}

	var h *held
	var in *writer
	var fresh bool
	for {
		h, in, fresh = p.claim(lamina, caller, w)
		if h.producer != caller {
			own(w, ReasonToken, http.StatusForbidden, "another producer's lamina")
			return true, false
		}
		if fresh {
			break
		}
		// Another request of the segment is admitting it: wait for it.
		<-h.ready
		if h.err == nil {
			break
		}
		// That one found it was not to be taken; this one asks again.
	}
	defer h.leave(in)
	if fresh {
		if why, ok := p.admit(w, r, h, caller, c, key, lamina); !ok {
			p.unclaim(h, errors.New(why))
			if why == "" {
				// Refused outright: the answer is written.
				return true, false
			}
			if h.writable(in) != nil {
				// Superseded meanwhile: its body cannot be read any more, and
				// the newer request has the segment to itself.
				w.Header().Set("Retry-After", "1")
				own(w, ReasonBusy, http.StatusServiceUnavailable, errSuperseded.Error())
				return true, false
			}
			p.passed.Add(1)
			w.Header().Set(upload.HdrPass, why)
			p.Log.Info("passed through rather than accepted", "producer", caller.String(), "key", key, "why", why)

			return false, false
		}
	}

	return true, p.take(w, r, h, in, live)
}

// claim is the entry of a lamina, made when there is none: fresh says the
// caller is to admit it and close ready. The caller's request becomes the
// segment's writer here, before it waits for anything, unless the lamina is
// another producer's.
func (p *Proxy) claim(lamina, caller pdid.Id, w http.ResponseWriter) (*held, *writer, bool) {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	if p.held == nil {
		p.held = map[pdid.Id]*held{}
	}
	if h, ok := p.held[lamina]; ok {
		if h.producer != caller {
			return h, nil, false
		}

		return h, h.arrive(w), false
	}
	h := newHeld(lamina, caller, "", nil, 0, time.Time{})
	p.held[lamina] = h

	return h, h.arrive(w), true
}

// forget drops an entry.
func (p *Proxy) forget(h *held) {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	if p.held[h.lamina] == h {
		delete(p.held, h.lamina)
	}
}

// stopping says the satellite is stopping: its deliveries have ended, so
// what it took now would only be lost.
func (p *Proxy) stopping() bool { return p.ctx != nil && p.ctx.Err() != nil }

// unclaim drops an entry that was not admitted, and lets those waiting
// on it go.
func (p *Proxy) unclaim(h *held, err error) {
	p.forget(h)
	h.err = err
	close(h.ready)
}

// admit decides whether a new segment is taken: the satellite takes
// `accepted`, the request starts it, the handoff is the producer's and
// every token in it checks, the pool and the producer's share have room,
// and the CP records the satellite as the lamina's holder. Not taken, it
// answers the Shale-Pass reason to pass it through, or "" once it has
// refused the request itself.
func (p *Proxy) admit(w http.ResponseWriter, r *http.Request, h *held, caller pdid.Id, c *api.TokenClaims, key string, lamina pdid.Id) (string, bool) {
	if p.Refuse || p.retained == nil || p.stopping() {
		return upload.PassRefused, false
	}
	off, err := strconv.ParseInt(strings.TrimSpace(r.Header.Get(storage.HdrUploadOffset)), 10, 64)
	if err != nil || off < 0 {
		own(w, ReasonRequest, http.StatusBadRequest, "no Upload-Offset")
		return "", false
	}
	if off != 0 {
		// It holds nothing of this segment, and the producer let go of
		// what is below off: told so, the producer cuts it short.
		w.Header().Set(upload.HdrAccepted, "0")
		w.Header().Set(storage.HdrUploadOffset, "0")
		own(w, ReasonRequest, http.StatusConflict, "the satellite holds nothing of this segment")
		return "", false
	}
	hd, err := upload.DecodeHandoff(r.Header.Get(upload.HdrHandoff))
	if err != nil {
		own(w, ReasonRequest, http.StatusBadRequest, "no handoff: "+err.Error())
		return "", false
	}
	if err := p.checkHandoff(hd, caller, lamina, key); err != nil {
		p.Log.Info("refused a handoff", "producer", caller.String(), "key", key, "err", err.Error())
		own(w, ReasonToken, http.StatusForbidden, err.Error())
		return "", false
	}

	reserve := reservation(r, hd.GetAllocation(), c.GetMaxLength())
	if ok, why := p.retained.admit(caller, reserve); !ok {
		return why, false
	}
	if p.deliveredAs(lamina, h) {
		// Another segment's: the producer has this one allocated its own.
		p.retained.free(caller, reserve)
		return upload.PassRefused, false
	}
	if p.isUnsure(lamina) {
		p.retained.free(caller, reserve)
		return upload.PassUnrecorded, false
	}
	if p.record != nil {
		rctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		err := p.record(rctx, lamina)
		cancel()
		if err != nil {
			p.retained.free(caller, reserve)
			p.Log.Warn("the CP did not record the satellite as the lamina's holder", "key", key, "err", err.Error())
			p.disown(lamina, err)
			return upload.PassUnrecorded, false
		}
	}

	started := time.UnixMilli(c.GetRecord().GetDateStartedMs())
	if v, err := time.Parse(time.RFC3339Nano, r.Header.Get(storage.HdrDateStarted)); err == nil {
		started = v
	}
	h.key, h.handoff, h.maxLen, h.started, h.charged = key, hd, c.GetMaxLength(), started, reserve
	if up := hd.GetUptimeMs(); up > 0 {
		h.began = time.Now().Add(-time.Duration(up) * time.Millisecond)
	}
	close(h.ready)
	p.Log.Info("accepted", "producer", caller.String(), "key", key, "reserved", reserve)
	go p.deliver(h)

	return "", true
}

// disown sees to it that the CP does not keep the satellite as the holder of
// a lamina it asked to be the holder of, unless the CP refused: no answer may
// be one that was lost on its way, and the lamina, which the producer goes on
// with, would be made LOST as the satellite restarts (§41.9). It asks until
// it is answered. Until then the lamina is passed through.
func (p *Proxy) disown(lamina pdid.Id, err error) {
	if !upload.Refused(err) {
		p.letLamina(lamina)
	}
}

// letLamina has the CP not keep the satellite as a lamina's holder, asking
// until it is answered.
func (p *Proxy) letLamina(lamina pdid.Id) {
	if p.release == nil {
		return
	}
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	if p.unsure[lamina] {
		return
	}
	if p.unsure == nil {
		p.unsure = map[pdid.Id]bool{}
	}
	p.unsure[lamina] = true
	base := p.ctx
	if base == nil {
		base = context.Background()
	}
	go func() {
		defer func() {
			p.heldMu.Lock()
			defer p.heldMu.Unlock()
			delete(p.unsure, lamina)
		}()
		for wait := time.Second; ; wait = min(2*wait, 30*time.Second) {
			ctx, cancel := context.WithTimeout(base, 10*time.Second)
			err := p.release(ctx, lamina)
			cancel()
			if err == nil || upload.Refused(err) {
				return
			}
			select {
			case <-base.Done():
				return
			case <-time.After(wait):
			}
		}
	}()
}

func (p *Proxy) isUnsure(lamina pdid.Id) bool {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()

	return p.unsure[lamina]
}

// reservation is what a new segment reserves of the pool: the size its
// upload says it will be, else the allocation's size hint, at least a
// part, at most max_length.
func reservation(r *http.Request, al *api.Allocation, maxLen int64) int64 {
	n := al.GetSizeHint()
	for _, k := range []string{storage.HdrUploadLength, storage.HdrSizeHint} {
		if v, err := strconv.ParseInt(r.Header.Get(k), 10, 64); err == nil && v > n {
			n = v
		}
	}
	if r.ContentLength > n {
		n = r.ContentLength
	}
	n = max(n, minReserve)
	if maxLen > 0 && n > maxLen {
		n = maxLen
	}

	return n
}

// checkHandoff checks the allocation a producer hands over: its lamina is
// the one the request's token records, the request's key is one of its
// candidates', and every candidate's token is one the node it names
// would take, issued to this producer for this lamina and this attempt
// (§41.3, §41.9).
func (p *Proxy) checkHandoff(hd *api.Handoff, caller, lamina pdid.Id, key string) error {
	al := hd.GetAllocation()
	if string(al.GetLaminaId()) != string(lamina.Bytes()) {
		return errors.New("the handoff names another lamina than the token")
	}
	if len(al.GetCandidates()) == 0 {
		return errors.New("the handoff has no candidates")
	}
	ours := false
	for i, cand := range al.GetCandidates() {
		c, err := p.Verifier.Verify(cand.GetToken())
		if err != nil {
			return fmt.Errorf("candidate %d: %w", i, err)
		}
		node, err := pdid.From(cand.GetNodeId())
		if err != nil || node.Domain() != DomNode || string(c.GetAud()) != string(node.Bytes()) {
			return fmt.Errorf("candidate %d: the token names another node", i)
		}
		if err := token.Check(c, c.GetAud(), api.TokenOp_TOKEN_OP_PUT); err != nil {
			return fmt.Errorf("candidate %d: %w", i, err)
		}
		if c.GetLaminaKey() == "" || c.GetLaminaKey() != cand.GetLaminaKey() {
			return fmt.Errorf("candidate %d: the token names another key", i)
		}
		if actor, err := pdid.From(c.GetActor()); err != nil || actor != caller {
			return fmt.Errorf("candidate %d: the token was issued to another producer", i)
		}
		if string(c.GetRecord().GetLaminaId()) != string(lamina.Bytes()) {
			return fmt.Errorf("candidate %d: the token is for another lamina", i)
		}
		if len(cand.GetAttemptId()) > 0 && string(c.GetAttemptId()) != string(cand.GetAttemptId()) {
			return fmt.Errorf("candidate %d: the token is for another attempt", i)
		}
		if c.GetRecord().GetCaptureEpoch() != al.GetCaptureEpoch() {
			return fmt.Errorf("candidate %d: the token is for another capture", i)
		}
		if cand.GetLaminaKey() == key {
			ours = true
		}
	}
	if !ours {
		return errors.New("the request's key is none of the handoff's candidates'")
	}

	return nil
}

// take reads a request's bytes into a segment the satellite holds, and
// answers what it holds: 204 with more to come, 202 once the producer
// sent the whole segment. in is the request as the segment's writer: once a
// newer one arrives, or the segment is let go, it takes nothing more and is
// answered so. live, when not nil, is handed what it takes, as it takes it
// (§41.8). It answers whether what it read goes on from where the next
// request will: the body read to its end, or a prefix of it the pool had
// room for.
func (p *Proxy) take(w http.ResponseWriter, r *http.Request, h *held, in *writer, live *tap) bool {
	h.touch()
	answer := func(status int, n int64) { p.answerHeld(w, h, status, n) }
	n, closed, _ := h.state()
	if closed {
		answer(http.StatusAccepted, n)
		return false
	}
	// refuse answers a request that may not write, or that broke, as a node
	// answers one: where the segment stands, to resume from (§12.5). An
	// answer without a word would be a 200.
	refuse := func(err error) {
		if errors.Is(err, errLetGo) {
			own(w, ReasonRequest, http.StatusGone, err.Error())
			return
		}
		w.Header().Set("Retry-After", "1")
		w.Header().Set(HdrSatellite, ReasonBusy)
		answer(http.StatusServiceUnavailable, -1)
	}
	if err := h.writable(in); err != nil {
		refuse(err)
		return false
	}
	// From here on n moves by this request alone, or not at all.
	n = h.Len()
	off, err := strconv.ParseInt(strings.TrimSpace(r.Header.Get(storage.HdrUploadOffset)), 10, 64)
	if err != nil || off != n {
		// Not where the satellite stands: from there, as a node answers.
		answer(http.StatusConflict, n)
		return false
	}
	h.mu.Lock()
	full := h.n >= h.charged
	h.mu.Unlock()
	if full && !p.retained.hasRoom() {
		// Past its reservation, and the pool has no room at all: the rest
		// waits at the producer (§41.9).
		w.Header().Set(upload.HdrAccepted, strconv.FormatInt(n, 10))
		w.Header().Set("Retry-After", acceptedRetryAfter)
		own(w, ReasonBusy, http.StatusServiceUnavailable, "the retained pool is full")
		return false
	}

	buf := make([]byte, 32<<10)
	for {
		k, rerr := r.Body.Read(buf)
		if k > 0 {
			m, err := h.append(in, buf[:k], p.retained)
			if errors.Is(err, errTooLong) {
				w.Header().Set(upload.HdrAccepted, strconv.FormatInt(n, 10))
				own(w, ReasonRequest, http.StatusRequestEntityTooLarge, err.Error())
				return false
			}
			if err != nil {
				refuse(err)
				return false
			}
			n += int64(m)
			p.acceptedBytes.Add(int64(m))
			if live != nil {
				live.write(buf[:m])
			}
			if m < k {
				// No room for more than m: what it holds stays, and the rest
				// waits at the producer until there is (§41.9).
				p.Log.Info("the retained pool is full; the producer keeps the rest for now", "key", h.key, "held", n)
				w.Header().Set("Retry-After", acceptedRetryAfter)
				answer(http.StatusNoContent, n)
				return true
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			// The producer went away, a newer request took over, or the
			// segment was let go: what came stays, and the producer asks
			// where the segment stands when it is back.
			if err := h.writable(in); err != nil {
				rerr = err
			}
			refuse(rerr)
			return false
		}
	}

	if strings.TrimSpace(r.Header.Get(storage.HdrUploadComplete)) != "?1" {
		answer(http.StatusNoContent, n)
		return true
	}
	if v := r.Header.Get(storage.HdrUploadLength); v != "" {
		if l, err := strconv.ParseInt(v, 10, 64); err != nil || l != n {
			answer(http.StatusConflict, n)
			return false
		}
	}
	ended := r.Trailer.Get(storage.HdrDateEnded)
	if ended == "" {
		ended = r.Header.Get(storage.HdrDateEnded)
	}
	t, _ := time.Parse(time.RFC3339Nano, ended)
	if err := h.end(in, t); err != nil {
		refuse(err)
		return false
	}
	answer(http.StatusAccepted, n)

	return true
}

// answerHeld answers that the satellite holds a segment's bytes below n, or
// all it has of them when n is negative, which are its to lose from then on: unless it let the segment go, or is
// stopping and would lose them. A segment a node has is not lost with it.
func (p *Proxy) answerHeld(w http.ResponseWriter, h *held, status int, n int64) {
	h.mu.Lock()
	delivered := h.delivered
	h.mu.Unlock()
	if p.stopping() && !delivered {
		w.Header().Set("Retry-After", acceptedRetryAfter)
		own(w, ReasonBusy, http.StatusServiceUnavailable, "the satellite is stopping")
		return
	}
	n, whole, ok := h.ack(n)
	if !ok {
		own(w, ReasonRequest, http.StatusGone, errLetGo.Error())
		return
	}
	w.Header().Set(upload.HdrAccepted, strconv.FormatInt(n, 10))
	w.Header().Set(storage.HdrUploadOffset, strconv.FormatInt(n, 10))
	if whole {
		w.Header().Set(storage.HdrUploadComplete, "?1")
	} else {
		w.Header().Set(storage.HdrUploadComplete, "?0")
	}
	w.WriteHeader(status)
}

// headHeld answers where a segment the satellite holds stands; one it
// does not hold is passed on to the node.
func (p *Proxy) headHeld(w http.ResponseWriter, caller, lamina pdid.Id) bool {
	h := p.heldOf(lamina)
	if h == nil || h.producer != caller {
		return false
	}
	select {
	case <-h.ready:
	default:
		return false
	}
	if h.err != nil || h.gone() {
		return false
	}
	p.answerHeld(w, h, http.StatusOK, -1)

	return true
}

// ---- delivery -------------------------------------------------------

// nodeRouter sends a delivery's requests to the node each candidate
// names, at the address the CP gives the satellite for it (§41.3).
type nodeRouter struct {
	ctx    context.Context
	routes *routes
}

func (r nodeRouter) Route(cand *api.Candidate) (string, bool, error) {
	node, err := pdid.From(cand.GetNodeId())
	if err != nil {
		return "", false, err
	}
	base, err := r.routes.base(r.ctx, node)

	return base, false, err
}

func (nodeRouter) Prepare(*http.Request, bool, *upload.Request) {}
func (nodeRouter) Sent(bool)                                    {}
func (nodeRouter) Failed(error)                                 {}
func (nodeRouter) Succeeded()                                   {}
func (nodeRouter) DirectFailed()                                {}

// limits are a handoff's timeouts, within reason.
func limits(hd *api.Handoff) (resume, abandon, retryCap time.Duration, retries int) {
	clamp := func(ms int64, def, lo, hi time.Duration) time.Duration {
		d := time.Duration(ms) * time.Millisecond
		if d <= 0 {
			return def
		}

		return min(max(d, lo), hi)
	}
	resume = clamp(hd.GetResumeTimeoutMs(), 2*time.Minute, time.Second, time.Hour)
	abandon = clamp(hd.GetAbandonTimeoutMs(), 5*time.Minute, time.Second, time.Hour)
	retryCap = clamp(hd.GetRetryAfterCapMs(), 2*time.Minute, time.Second, time.Hour)
	retries = int(hd.GetPlacementRetries())
	if retries <= 0 || retries > 10 {
		retries = 3
	}

	return
}

// deliver uploads a held segment to its candidates, as the producer would
// have (§13), in its name: the tokens are the producer's, and the CP takes
// the satellite's calls for the producers assigned to it. Rounds that fail
// are tried again after a backoff, until abandon_timeout passes without
// any byte reaching a node; then the segment is given up and reported
// LOST, as a producer reports one it gives up. It begins once the producer was
// told that something is held: until then the producer may turn to the node
// itself, and two that send to one key supersede each other.
func (p *Proxy) deliver(h *held) {
	base := p.ctx
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithCancel(base)
	h.mu.Lock()
	h.cancel = cancel
	done := h.aborted != nil
	h.mu.Unlock()
	defer cancel()
	if done || !h.awaitAck(ctx) {
		// Let go before its delivery began.
		return
	}

	resume, abandon, retryCap, retries := limits(h.handoff)
	eng := &upload.Uploader{
		Cfg:     upload.Config{ResumeTimeout: resume, RetryAfterCap: retryCap, PlacementRetries: retries, Client: p.Client},
		Laminae: p.Laminae,
		Log:     p.Log.With("producer", h.producer.String()),
		Router:  nodeRouter{ctx: ctx, routes: p.routes},
		Hooks:   upload.Hooks{Stands: h.heard},
	}
	eng.Cfg.Defaults()
	// Bytes nobody of this process sent are an earlier one's, which only a
	// producer that says how long it has run knows apart (§12.5).
	eng.LeaveForeign = !h.began.IsZero()
	al := h.handoff.GetAllocation()
	var backoff time.Duration
	// Progress is a byte more sent at some node than before, whatever others
	// were sent earlier.
	lastProgress, moved := time.Now(), int64(0)
	sent := upload.Sent{}
	if eng.LeaveForeign {
		for k, n := range h.handoff.GetSent() {
			sent[k] = n
			moved += n
		}
	}
	for {
		res := eng.UploadSent(ctx, al, h, sent)
		if res.Stored {
			// Its entry stays for a while, so a producer that missed the 202
			// is told the same, rather than have the segment taken anew.
			if p.letGo(h, "delivered", true, nil) {
				p.delivered.Add(1)
			}
			p.Log.Info("delivered", "key", h.key, "bytes", h.Len(), "attempts", res.Attempts)
			return
		}
		if ctx.Err() != nil {
			return
		}
		if res.Allocation != nil {
			al = res.Allocation
		}
		var total int64
		for _, n := range sent {
			total += n
		}
		if total > moved {
			moved, lastProgress = total, time.Now()
		}
		if res.Foreign {
			next, err := p.allocateOwn(ctx, h, al, sent[res.ForeignKey])
			switch {
			case err == nil:
				p.Log.Info("the lamina holds what was recorded before a restart; the segment is delivered as its own", "key", h.key, "as", next.GetLaminaKey())
				al, eng.LeaveForeign = next, false
				continue
			case errors.Is(err, errNotOwn) || upload.Refused(err) || status.Code(err) == codes.ResourceExhausted:
				// As before satellites could ask: the segment's file replaces
				// what is there, rather than go nowhere.
				p.Log.Warn("no lamina of the segment's own", "key", h.key, "err", err.Error())
				eng.LeaveForeign = false
				continue
			}
			p.Log.Warn("allocate", "key", h.key, "err", err.Error())
		}
		if errors.Is(res.Err, upload.ErrExpired) {
			// The attempts outlived their TTL unrenewed. A producer would
			// ask for its slot again; the satellite asks for the next
			// candidate. Without one, the CP away say, the segment is kept as
			// after any round that failed, and the next round asks again.
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			next, err := p.Laminae.Reallocate(rctx, api.LaminaReallocateRequest_builder{Ref: api.LaminaRef_builder{Id: h.deliversAs().Bytes()}.Build()}.Build())
			cancel()
			if err != nil {
				p.Log.Warn("reallocate", "key", h.key, "err", err.Error())
			} else {
				al = next
			}
		}
		if time.Since(lastProgress) > abandon {
			p.giveUp(ctx, eng, h, res.Err)
			return
		}
		if backoff == 0 {
			backoff = time.Second
		} else {
			backoff = min(2*backoff, 30*time.Second)
		}
		p.Log.Warn("not delivered yet; keeping the segment", "key", h.key, "err", errText(res.Err), "retry_in", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

// errNotOwn is a segment that gets no lamina of its own.
var errNotOwn = errors.New("the lamina is the segment's own, or the answer is another's")

// allocateOwn has a segment whose lamina holds bytes of an earlier process of
// its producer allocated another, as the producer would have it (§12.5, §15).
// Where the segment was sent to that key itself, sent bytes of it, what is
// past them is somebody's who sends the same segment.
func (p *Proxy) allocateOwn(ctx context.Context, h *held, al *api.Allocation, sent int64) (*api.Allocation, error) {
	if sent > 0 {
		return nil, errNotOwn
	}
	started, _ := h.Span()
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	next, err := p.Laminae.Allocate(rctx, api.LaminaAllocateRequest_builder{
		Source:       api.SourceRef_builder{Id: al.GetSourceId()}.Build(),
		DateStarted:  timestamppb.New(started),
		After:        api.LaminaRef_builder{Id: h.lamina.Bytes()}.Build(),
		CaptureEpoch: al.GetCaptureEpoch(),
		UptimeMs:     max(1, time.Since(h.began).Milliseconds()),
	}.Build())
	if err != nil {
		return nil, err
	}
	id, err := pdid.From(next.GetLaminaId())
	if err != nil || p.heldOf(id) != nil || p.deliveredAs(id, h) {
		return nil, errNotOwn
	}
	if len(next.GetCandidates()) == 0 {
		// Nowhere to send it, and its row names the satellite.
		p.letLamina(id)
		return nil, errNotOwn
	}
	h.setAs(id)
	// Its row names the satellite, which holds nothing of it.
	p.letLamina(h.lamina)

	return next, nil
}

// deliveredAs says whether a segment other than h is delivered as a lamina
// its producer did not hand over.
func (p *Proxy) deliveredAs(lamina pdid.Id, h *held) bool {
	for _, o := range p.admitted() {
		if o != h && o.lamina != lamina && o.deliversAs() == lamina {
			return true
		}
	}

	return false
}

// giveUp lets a held segment go and reports it LOST, in the producer's name
// (§13, §41.9): in that order, so nothing is taken of a segment already
// given up. One the producer was never told is held is the producer's still,
// and goes with nothing said.
func (p *Proxy) giveUp(ctx context.Context, eng *upload.Uploader, h *held, why error) {
	reason := lostReason(why)
	if !p.letGo(h, reason, false, nil) {
		return
	}
	if _, _, acked := h.state(); acked == 0 {
		p.forget(h)
		return
	}
	p.reportLost(ctx, eng, h, reason)
}

func lostReason(why error) string {
	reason := "the satellite could not deliver what it accepted"
	if why != nil {
		reason += ": " + why.Error()
	}

	return reason
}

// reportLost reports a segment that was let go LOST, and forgets it.
func (p *Proxy) reportLost(ctx context.Context, eng *upload.Uploader, h *held, reason string) {
	p.Log.Warn("given up", "key", h.key, "bytes", h.Len(), "why", reason)
	eng.GiveUp(context.WithoutCancel(ctx), h.deliversAs().Bytes(), h.key, reason)
	p.forget(h)
}

// letGo lets a held segment go, unless it was already or cond, asked under
// h.mu, says not to: its bytes leave the pool, and one that no node has
// counts as given up if the producer was told it was held.
func (p *Proxy) letGo(h *held, why string, delivered bool, cond func() bool) bool {
	charged, ok := h.letGo(errors.New(why), delivered, cond)
	if !ok {
		return false
	}
	p.retained.free(h.producer, charged)
	if _, _, acked := h.state(); !delivered && acked > 0 {
		p.givenUp.Add(1)
	}

	return true
}

// finish lets a held segment go with nothing said, and forgets it.
func (p *Proxy) finish(h *held, why string) {
	p.letGo(h, why, false, nil)
	p.forget(h)
}

// takenBack lets go the segments the CP says their producers upload themselves
// after all, not having heard that they were taken (§41.9). They are the
// producers' still, so nothing is said of them; two that send one segment to
// one key would only end each other's requests.
func (p *Proxy) takenBack(laminae [][]byte) {
	if len(laminae) == 0 {
		return
	}
	for _, h := range p.admitted() {
		as := h.deliversAs()
		if !slices.ContainsFunc(laminae, func(b []byte) bool { return string(b) == string(h.lamina.Bytes()) || string(b) == string(as.Bytes()) }) {
			continue
		}
		p.Log.Info("the producer uploads the segment itself; let go", "producer", h.producer.String(), "key", h.key)
		if charged, ok := h.letGo(errTakenBack, false, nil); ok {
			p.retained.free(h.producer, charged)
		}
		p.forget(h)
		if as != h.lamina {
			p.letLamina(as)
		}
	}
}

var errTakenBack = errors.New("the producer uploads the segment itself")

// sweep lets go the segments whose producer stopped sending before they
// ended (§41.9): silent for its resume_timeout, after which the producer
// gives the segment up itself. What it was never told the satellite holds
// is still the producer's, and goes with nothing said; what a node took
// the start of, the node makes an incomplete lamina of by its abandon rule
// (§15); and the rest, which no node said it has, is reported LOST, which a
// node that has it after all undoes (§14). It forgets those
// delivered that the producer has not asked about for as long.
func (p *Proxy) sweep(ctx context.Context) {
	var reports sync.WaitGroup
	defer reports.Wait()
	place := make(chan struct{}, maxReports)
	for _, h := range p.admitted() {
		resume, _, _, _ := limits(h.handoff)
		h.mu.Lock()
		quiet := time.Since(h.touched) > resume+5*time.Second
		delivered := h.delivered
		h.mu.Unlock()
		if !quiet {
			continue
		}
		if delivered {
			p.forget(h)
			continue
		}
		// Decided with the letting go: a producer that is back by then is
		// served, and one that is told of a byte held is not told in vain.
		var acked int64
		var started bool
		if !p.letGo(h, lostReason(errStoppedSending), false, func() bool {
			acked, started = h.acked, h.startedLocked()
			return !h.closed && time.Since(h.touched) > resume+5*time.Second
		}) {
			continue
		}
		switch {
		case acked == 0:
			p.Log.Info("the producer went on without the satellite", "key", h.key)
			p.forget(h)
		case started:
			p.Log.Warn("the producer stopped sending; the node keeps what it has", "key", h.key, "held", h.Len())
			p.forget(h)
		default:
			// Beside each other: the CP may take long over one, and the rest
			// of the sweep does not wait for it.
			eng := &upload.Uploader{Laminae: p.Laminae, Log: p.Log}
			reports.Go(func() {
				place <- struct{}{}
				defer func() { <-place }()
				p.reportLost(ctx, eng, h, lostReason(errStoppedSending))
			})
		}
	}
}

// maxReports is how many losses a sweep reports at once.
const maxReports = 8

var errStoppedSending = errors.New("the producer stopped sending before any node took the segment")

// admitted is the entries there are, but those still being admitted.
func (p *Proxy) admitted() []*held {
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	hs := make([]*held, 0, len(p.held))
	for _, h := range p.held {
		select {
		case <-h.ready:
			if h.err == nil {
				hs = append(hs, h)
			}
		default:
		}
	}

	return hs
}

// stop reports every segment still held LOST as the satellite stops: what
// it accepted goes with the process (§41.9). Bounded, so a satellite that
// cannot reach the CP still stops; the CP finds what is not reported.
func (p *Proxy) stop(ctx context.Context) {
	hs := p.admitted()
	eng := &upload.Uploader{Laminae: p.Laminae, Log: p.Log}
	done := make(chan struct{}, len(hs))
	n := 0
	for _, h := range hs {
		reason := lostReason(errors.New("the satellite stopped"))
		p.letGo(h, reason, false, nil)
		h.mu.Lock()
		acked, delivered := h.acked, h.delivered
		h.mu.Unlock()
		if delivered || acked == 0 {
			p.forget(h)
			continue
		}
		// One let go already is being reported, by who may not live to: it
		// is reported again, which changes nothing.
		n++
		go func() {
			defer func() { done <- struct{}{} }()
			p.reportLost(ctx, eng, h, reason)
		}()
	}
	for ; n > 0; n-- {
		select {
		case <-done:
		case <-ctx.Done():
			return
		}
	}
}

// holding is the laminae held now, for the heartbeat.
func (p *Proxy) holding() [][]byte {
	hs := p.admitted()
	out := make([][]byte, 0, len(hs))
	for _, h := range hs {
		h.mu.Lock()
		if h.aborted == nil {
			out = append(out, h.lamina.Bytes())
			if h.as != pdid.Nil {
				out = append(out, h.as.Bytes())
			}
		}
		h.mu.Unlock()
	}

	return out
}
