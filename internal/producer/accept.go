package producer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/internal/upload"
)

// `retain: accepted` (§41.9): a segment is handed to the satellite, which
// takes its bytes into its own RAM and delivers them to the allocated node
// itself, failing over as the producer would. The producer sends the
// segment in parts, as under `written`; the satellite answers each with
// the offset below which it holds the bytes (Shale-Accepted), and the
// producer lets those go. Once the satellite holds the whole segment it
// answers 202, and the segment is handed off: neither stored nor lost
// here, the satellite's from then on.
//
// What the satellite will not take it passes through: the node's answer,
// marked Shale-Pass, and the producer goes on as under `committed`.
// Without a satellite, `accepted` is `committed`.

var (
	// errAcceptedLess is a satellite that holds less of a segment than
	// the producer already let go: what it lost cannot be sent again.
	errAcceptedLess = errors.New("the satellite holds less of the segment than was let go")
	// errHolderGone is a satellite that holds a segment's start and could
	// not be reached for resume_timeout.
	errHolderGone = errors.New("the satellite holding the segment's start could not be reached")
)

// handoff hands a segment to the satellite. ok false: the satellite did
// not take it, or there is none, and the segment goes as under
// `committed`, Passed set when the satellite passed it through. The segment
// keeps how far requests the satellite passed on may have reached the node
// at the first candidate's key.
func (u *Uploader) handoff(ctx context.Context, al *api.Allocation, seg *Segment) (Result, bool) {
	res := Result{Allocation: al}
	cands := al.GetCandidates()
	if len(cands) == 0 || len(cands[0].GetEndpoints()) == 0 || seg.wasPassed() {
		return res, false
	}
	if al.GetCaptureEpoch() != seg.CaptureEpoch {
		return res, false
	}
	cand := cands[0]
	if _, via := u.Satellite.route(cand.GetEndpoints()[0]); (!via || !u.Satellite.accepts()) && seg.Released() == 0 {
		if !u.plain.Swap(true) {
			u.Log.Info("retain: accepted takes a satellite that takes it; without one the segments go as under committed")
		}
		return res, false
	}
	u.plain.Store(false)
	key := cand.GetLaminaKey()
	if key == "" {
		key = al.GetLaminaKey()
	}
	abandon := time.Duration(al.GetLink().GetAbandonTimeoutSeconds()) * time.Second
	if abandon <= 0 {
		abandon = 5 * time.Minute
	}
	sent := map[string]int64{}
	for _, c := range cands {
		if n := seg.sent[c.GetLaminaKey()]; n > 0 {
			sent[c.GetLaminaKey()] = n
		}
	}
	hd := api.Handoff_builder{
		Allocation:       al,
		ResumeTimeoutMs:  u.Cfg.ResumeTimeout.Milliseconds(),
		AbandonTimeoutMs: abandon.Milliseconds(),
		RetryAfterCapMs:  u.Cfg.RetryAfterCap.Milliseconds(),
		PlacementRetries: int32(u.Cfg.PlacementRetries),
		Sent:             sent,
	}.Build()
	if _, err := upload.EncodeHandoff(hd); err != nil {
		return res, false
	}

	// The token is the first candidate's, renewed as an attempt's is: the
	// satellite checks it on every request (§41.3).
	ls := upload.NewLease(u.Laminae, u.Log, al, cand)
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	go ls.Keep(lctx)

	res.Attempts = 1
	offset := seg.Released()
	// sentMax is the furthest byte sent at the key: the satellite may have
	// passed some of it on to the node before it failed.
	sentMax := seg.sent[key]
	// foreign ends a segment at bytes of the lamina it never sent, which the
	// satellite took from the producer before it restarted, or a node did
	// (§12.5): the lamina is theirs.
	foreign := func() (Result, bool) {
		res.Foreign, res.Err = true, upload.ErrForeign

		return res, true
	}
	// cut ends a segment whose start only the satellite has (§41.9): it
	// delivers what it holds, if it is there to.
	cut := func(err error) (Result, bool) {
		u.Log.Warn("handed-off segment cut short at what the satellite holds", "key", al.GetLaminaKey(), "offset", seg.Released(), "err", err.Error())
		res.Cut, res.Err = true, err

		return res, true
	}
	// doubt says the satellite may have taken some of the segment, or be
	// recorded as its holder, for all the producer was answered. leave goes on
	// without it, and says so to the CP: it is not to deliver what the
	// producer uploads, nor to lose it.
	doubt := false
	leave := func() (Result, bool) {
		if doubt {
			seg.back = &takenBack{lamina: al.GetLaminaId(), attempt: cand.GetAttemptId(), key: key}
			seg.pass()
		}

		return res, false
	}
	lastProgress := time.Now()
	for {
		if ctx.Err() != nil {
			res.Err = ctx.Err()
			return res, true
		}
		tok, err := ls.Token(ctx)
		if err != nil {
			if seg.Released() > 0 {
				return cut(err)
			}
			return leave()
		}
		base, ok := u.Satellite.holder()
		if !ok {
			if seg.Released() > 0 {
				return cut(errHolderGone)
			}
			return leave()
		}
		edit := func(req *http.Request) {
			req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
			if offset > 0 {
				return
			}
			if u.Uptime != nil {
				hd.SetUptimeMs(u.Uptime())
			}
			if v, err := upload.EncodeHandoff(hd); err == nil {
				req.Header.Set(upload.HdrHandoff, v)
			}
		}
		r := u.engine.Put(ctx, base+"/"+key, true, tok, al, seg, offset, u.Cfg.AcceptPart, edit)
		sentBefore := sentMax
		// What a satellite or a node answers 409 it refused whole.
		if offset+r.Sent > sentMax && !r.Whole() {
			sentMax = offset + r.Sent
			seg.sent[key] = sentMax
		}
		if ctx.Err() != nil {
			res.Err = ctx.Err()
			return res, true
		}
		accepted, holds := acceptedOf(r.Resp)
		if !untaken(r) {
			doubt = true
		}
		switch {
		case r.Resp != nil && r.Resp.Header.Get(upload.HdrPass) != "":
			// Passed through: the node's answer. The producer keeps the
			// bytes, as under `committed`, and the segment goes on that way.
			u.Satellite.succeeded()
			u.countPassed(r.Resp.Header.Get(upload.HdrPass))
			if seg.Released() > 0 {
				return cut(errAcceptedLess)
			}
			seg.pass()
			res.Passed = true
			if r.Status == http.StatusOK && offset == 0 && sentBefore == 0 {
				return foreign()
			}
			if (r.Status == http.StatusCreated || r.Status == http.StatusOK) && r.Complete && !r.Incomplete {
				res.Stored = true
				return res, true
			}

			return leave()
		case r.Status == http.StatusAccepted && holds:
			u.Satellite.succeeded()
			if seg.Released() == 0 && accepted > sentBefore && !(seg.Closed() && accepted == seg.Len()) {
				// Closed, and not by this request.
				return foreign()
			}
			if !seg.Closed() || accepted != seg.Len() {
				// Not what was sent: ask where it stands.
				break
			}
			seg.Release(accepted)
			res.HandedOff = true

			return res, true
		case (r.Status == http.StatusNoContent || r.Status == http.StatusConflict) && holds:
			u.Satellite.succeeded()
			if accepted < seg.Released() {
				return cut(errAcceptedLess)
			}
			if accepted > max(sentMax, offset) && seg.Released() == 0 {
				return foreign()
			}
			if accepted > max(sentMax, offset) {
				return cut(fmt.Errorf("the satellite holds %d bytes of a segment %d of which were sent", accepted, sentMax))
			}
			moved := accepted > offset
			if moved {
				lastProgress = time.Now()
			}
			offset = accepted
			seg.Release(accepted)
			if !moved && r.Status == http.StatusNoContent {
				// It took nothing of this request: no room for more yet.
				if time.Since(lastProgress) > u.Cfg.ResumeTimeout {
					return cut(errors.New("the satellite stayed full past resume_timeout"))
				}
				if !sleep(ctx, u.retryAfterOf(r.Resp)) {
					res.Err = ctx.Err()
					return res, true
				}
			}
			continue
		case r.Status == http.StatusServiceUnavailable:
			// No room at the satellite for more: wait, as for a busy node.
			u.Satellite.succeeded()
			if holds && accepted > offset && accepted <= sentMax {
				// It ended the request itself, and holds that much of it.
				offset, lastProgress = accepted, time.Now()
				seg.Release(accepted)
			}
			if time.Since(lastProgress) > u.Cfg.ResumeTimeout {
				if seg.Released() > 0 {
					return cut(errors.New("the satellite stayed full past resume_timeout"))
				}
				return leave()
			}
			wait := u.engine.Cfg.RetryAfterCap
			if r.Offset > 0 {
				wait = min(time.Duration(r.Offset)*time.Second, wait)
			}
			if !sleep(ctx, wait) {
				res.Err = ctx.Err()
				return res, true
			}
			continue
		case r.Resp != nil && r.Err == nil && !upload.SatelliteFailure(true, r.Resp, nil):
			// A refusal of the satellite's own, a token it would not take
			// say: as under `committed`, while it holds nothing.
			u.Satellite.succeeded()
			if seg.Released() == 0 {
				u.Log.Info("the satellite did not take the segment; as under committed", "key", al.GetLaminaKey(), "status", r.Status, "why", r.Resp.Header.Get(upload.HdrSatellite))
				return leave()
			}
			return cut(fmt.Errorf("the satellite refused: %d", r.Status))
		default:
			u.satelliteFailed(r.Failure())
		}

		// No answer, or one that says nothing of what it holds: ask the
		// satellite where the segment stands, and resume from there.
		held, whole, herr := u.heldAt(ctx, base, key, tok)
		switch {
		case herr == nil && whole && seg.Closed() && (held == seg.Len() || held < 0):
			// Whole at the satellite, or at a node it delivered to already:
			// the answer that said so did not arrive.
			if held < 0 {
				held = seg.Len()
			}
			seg.Release(held)
			res.HandedOff = true
			return res, true
		case herr == nil:
			if held < seg.Released() {
				return cut(errAcceptedLess)
			}
			if held == 0 {
				// It holds nothing: nothing ties the segment to it.
				return leave()
			}
			if held > max(sentMax, offset) && seg.Released() == 0 {
				return foreign()
			}
			if held > max(sentMax, offset) {
				return cut(fmt.Errorf("the satellite holds %d bytes of a segment %d of which were sent", held, sentMax))
			}
			if held > offset {
				lastProgress = time.Now()
			}
			offset = held
			seg.Release(held)
		case seg.Released() == 0:
			// Unreachable, and it holds nothing of ours: as under
			// `committed`, wherever requests go now.
			return leave()
		}
		if time.Since(lastProgress) > u.Cfg.ResumeTimeout {
			return cut(errHolderGone)
		}
		if !sleep(ctx, 2*time.Second) {
			res.Err = ctx.Err()
			return res, true
		}
	}
}

// untaken says whether an answer rules out that the satellite took any of a
// segment it was offered: it passed the request through without asking the CP
// to record it, or refused the request itself.
func untaken(r upload.Reply) bool {
	if r.Resp == nil {
		return false
	}
	if why := r.Resp.Header.Get(upload.HdrPass); why != "" {
		return why != upload.PassUnrecorded
	}

	return r.Status >= 400 && r.Status < 500 && r.Status != http.StatusConflict && r.Status != http.StatusGone
}

// takenBack is a lamina to be taken back from the satellite it was offered
// to, by the attempt the producer uploads it with.
type takenBack struct {
	lamina, attempt []byte
	key             string
	told            atomic.Bool
}

// takeBackWait is how long an upload waits for the CP to hear that it is the
// producer's before it begins, and asks on beside it.
const takeBackWait = 3 * time.Second

// takeBack tells the CP that a segment that was offered to the satellite is
// the producer's to upload (§41.9): once before the upload, so that the
// satellite is off it first where the CP can be asked, and then beside it
// until the CP answers. A CP that does not know the field renews the attempt.
// It answers what ends the asking.
func (u *Uploader) takeBack(ctx context.Context, seg *Segment) context.CancelFunc {
	b := seg.back
	if b == nil || b.told.Load() || u.Laminae == nil {
		return func() {}
	}
	ask := func(wait time.Duration) bool {
		rctx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		_, err := u.Laminae.Renew(rctx, api.LaminaRenewRequest_builder{
			Ref: api.LaminaRef_builder{Id: b.lamina}.Build(), Attempt: api.AttemptRef_builder{Id: b.attempt}.Build(), TakeBack: true,
		}.Build())
		if err != nil && !upload.Refused(err) {
			u.Log.Warn("the CP does not know yet that the segment is not the satellite's", "key", b.key, "err", err.Error())
			return false
		}
		b.told.Store(true)

		return true
	}
	if ask(takeBackWait) {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		for wait := time.Second; sleep(ctx, wait) && !ask(10*time.Second); wait = min(2*wait, 30*time.Second) {
		}
	}()

	return cancel
}

// acceptedOf is the offset an answer says the satellite holds below.
func acceptedOf(resp *http.Response) (int64, bool) {
	if resp == nil {
		return 0, false
	}
	s := strings.TrimSpace(resp.Header.Get(upload.HdrAccepted))
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, false
	}

	return v, true
}

// heldAt asks the satellite how much of the segment it holds: the offset,
// and whether that is the whole of it; nothing it holds is 0, and -1 with
// whole is a segment a node has complete, which the satellite delivered.
func (u *Uploader) heldAt(ctx context.Context, base, key, tok string) (int64, bool, error) {
	hctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(hctx, http.MethodHead, base+"/"+key, nil)
	if err != nil {
		return 0, false, err
	}
	req.Header.Set("Authorization", token.Scheme+" "+tok)
	req.Header.Set(upload.HdrRetain, upload.RetainAccepted)
	u.Satellite.prepare(req, true)
	resp, err := u.Cfg.Client.Do(req)
	if err != nil {
		return 0, false, err
	}
	resp.Body.Close()
	if upload.SatelliteFailure(true, resp, nil) {
		return 0, false, fmt.Errorf("the satellite refused: %d", resp.StatusCode)
	}
	v, ok := acceptedOf(resp)
	if !ok {
		// The node's answer, passed on: the satellite holds nothing of it,
		// and the node may have it whole. A lamina it closed without
		// the tail is not that (§15).
		if resp.StatusCode == http.StatusOK && strings.TrimSpace(resp.Header.Get(storage.HdrUploadComplete)) == "?1" &&
			strings.TrimSpace(resp.Header.Get(storage.HdrIncomplete)) != "?1" {
			return -1, true, nil
		}
		return 0, false, nil
	}

	return v, strings.TrimSpace(resp.Header.Get(storage.HdrUploadComplete)) == "?1", nil
}

// retryAfterOf is how long an answer says to wait, within retry_after_cap.
func (u *Uploader) retryAfterOf(resp *http.Response) time.Duration {
	wait := 5 * time.Second
	if resp != nil {
		if v, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get(storage.HdrRetryAfter))); err == nil && v > 0 {
			wait = time.Duration(v) * time.Second
		}
	}

	return min(wait, u.engine.Cfg.RetryAfterCap)
}

// countPassed counts a request the satellite passed through.
func (u *Uploader) countPassed(why string) {
	u.passed.Add(1)
	if u.Satellite != nil {
		u.Satellite.passed.Add(1)
		u.Satellite.passedTotal.Add(1)
	}
	if u.m != nil {
		u.m.acceptPassed.Add(context.Background(), 1, reasonAttr(why))
	}
}
