package relay

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lesomnus/payday/pdid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/fmp4"
)

// A source is one camera as the relay sees it (§39.3, §39.4): the producer
// stream that feeds it, the group of pictures since the last keyframe, the
// recent window, and the viewers watching. Bytes flow at all times or only
// while someone watches, as the producer's live policy says.

// feeder is what a source asks of the producer attached to it.
type feeder interface {
	start(source pdid.Id)
	stop(source pdid.Id)
}

// sink is where a source's samples go: one per viewer. A video sample is
// Annex B, a keyframe with its parameter sets in front; an audio sample
// is one Opus packet.
type sink interface {
	write(sm sample)
	writeAudio(data []byte, d time.Duration)
}

// sample is one video access unit, as the pacer releases it and as it is
// kept for a joining viewer: media is its decode time on the stream's
// clock, which names the frame (§39.4), and st when its fragment passed
// the producer and came here.
type sample struct {
	data  []byte
	d     time.Duration
	media time.Duration
	st    stamps
	// owed says it goes to a joining viewer from the group of pictures
	// (catchUp), not at its time.
	owed bool
}

// publisher is a stream whose token names a source (§39.3): the producer's
// own, or a satellite's that feeds the producer's sources from its uploads
// (§41.8). One of them is the source's feeder at a time: a satellite that
// feeds the source, the last to say so, else the producer's own stream, the
// last authorized. The others wait, and send nothing: the relay never
// started them, or told them Stop.
type publisher struct {
	satellite bool
	// feeds says it would feed the source now: a producer's stream always,
	// a satellite's while its last Feed named the source.
	feeds bool
	// order is when it was authorized (a producer's stream) or began to
	// feed (a satellite's), on the registry's counter: the larger is newer.
	order uint64
	grant *api.CaptureEpochGrant
	// always and window are its token's live policy and recent window, the
	// source's while it is the feeder.
	always bool
	window time.Duration
}

type source struct {
	id pdid.Id
	r  *Relay

	mu            sync.Mutex
	feeder        feeder
	publishers    map[feeder]*publisher
	managed       bool
	epoch         string
	epochSequence int64
	epochDenied   bool
	stopped       bool
	initEpoch     string
	paceWake      chan struct{}
	// always says the feeder's policy is `always` (§39.3): started at
	// attach, and never stopped for want of viewers.
	always  bool
	started bool
	// init is the stream's init segment, once it came; params the video
	// track's parameter sets in Annex B, put in front of every keyframe a
	// viewer gets.
	init   *fmp4.Init
	params []byte
	gop    []sample
	// The recent window (§39.4): as long as the token said, none when it
	// said nothing.
	window time.Duration
	ring   *ring
	// seq is the last fragment's number, 0 before the first.
	seq uint32
	// The samples fanOut found, sent to the viewers when their timestamps
	// say (pace.go); pacing says a pacer runs.
	paced   []pacedSample
	clock   playout
	pacing  bool
	viewers map[string]sink
	// joining are the viewers whose connection is not up yet: nothing is
	// sent to them until catchUp hands them the group of pictures, so
	// what they get first is that, whole, and nothing of it twice.
	joining map[string]bool
	// catching are the viewers handed the keyframe and being sent the rest
	// of the group faster than real time (catchUp): what the pacer
	// releases meanwhile joins the end of what each is owed, until it has
	// caught up and the pacer sends it what comes, as to any viewer.
	catching map[string]*owed
	idle     *time.Timer
	// Bytes and units, for the heartbeat.
	bytes int64
}

func newSource(r *Relay, id pdid.Id) *source {
	return &source{id: id, r: r, publishers: map[feeder]*publisher{}, viewers: map[string]sink{}, joining: map[string]bool{}, catching: map[string]*owed{}, ring: newRing(), paceWake: make(chan struct{})}
}

// attach makes a producer stream the feeder of this source; a stream
// already feeding it is superseded (the producer re-attached). `always`
// is the producer's live policy for this attachment (§39.3) and `window`
// how much of the stream is kept for the recent window (§39.4).
func (s *source) attach(f feeder, always bool, window time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.feeder != nil && s.feeder != f {
		// A second stream from the producer replaces the first; the
		// first's end then changes nothing (detach compares).
		s.r.log.Info("producer re-attached", "source", s.id.String())
	}
	s.feeder = f
	s.always = always
	s.window = window
	// A new stream begins with its own init segment: what the ring holds
	// is another's.
	s.ring.reset()
	s.seq = 0
	s.restartPacing()
	if s.idle != nil {
		s.idle.Stop()
		s.idle = nil
	}
	// `always`, or a viewer was waiting: ask for bytes right away.
	if always || len(s.viewers) > 0 {
		s.started = true
		go f.start(s.id)
	} else {
		s.started = false
	}
}

// detach forgets a stream that went away; viewers stay and get bytes again
// from the next feeder: another stream that publishes the source, at once,
// or the producer when it is back. The init segment stays: a producer that
// attaches again sends the same camera.
func (s *source) detach(f feeder) {
	s.mu.Lock()
	delete(s.publishers, f)
	if s.feeder != f {
		s.mu.Unlock()
		return
	}
	s.gop = nil
	s.ring.reset()
	s.seq = 0
	s.restartPacing()
	s.feeder, s.started = nil, false
	action := s.electLocked()
	s.mu.Unlock()
	if action != nil {
		action()
	}
}

// best is the publisher that feeds the source (§39.3): among those that
// would and whose grant still holds, a satellite before the producer's own
// stream, and the newer of two of a kind. Nil when none would; with the
// lock held.
func (s *source) best() feeder {
	var bf feeder
	var bp *publisher
	for f, p := range s.publishers {
		if !p.feeds || s.checkGrant(p.grant) != nil {
			continue
		}
		if bp == nil || p.satellite && !bp.satellite || p.satellite == bp.satellite && p.order > bp.order {
			bf, bp = f, p
		}
	}

	return bf
}

// electLocked makes the best publisher the feeder, with its policy, when it
// is not already, and answers what to tell the streams once the lock is
// let go: the one that fed it Stop, the new one Start when the source is
// started. A source nobody would feed is left without a feeder, not
// started, until one would.
func (s *source) electLocked() func() {
	old, next := s.feeder, s.best()
	if next == old {
		return nil
	}
	wasStarted := s.started
	s.feeder = next
	if next == nil {
		s.started = false
		s.gop = nil
		s.ring.reset()
		s.seq = 0
		s.restartPacing()
	} else {
		p := s.publishers[next]
		s.always, s.window = p.always, p.window
		prime := s.managed && !s.stopped && s.init == nil
		s.started = !s.stopped && (s.always || len(s.viewers) > 0 || prime)
	}
	start := next != nil && s.started
	if s.r != nil && s.r.m != nil && old != nil && next != nil {
		s.r.m.handoffs.Add(context.Background(), 1)
	}
	if s.r != nil && s.r.log != nil && old != nil && next != nil {
		s.r.log.Info("feeder changed", "source", s.id.String(), "satellite", s.publishers[next].satellite)
	}

	return func() {
		if old != nil && wasStarted {
			old.stop(s.id)
		}
		if start {
			next.start(s.id)
		}
	}
}

// feeds says whether a satellite's stream would feed the source now (Feed,
// §41.8), and answers what to tell the streams once the lock is let go.
func (s *source) feeds(f feeder, on bool) func() {
	s.mu.Lock()
	p := s.publishers[f]
	if p == nil || !p.satellite || p.feeds == on {
		s.mu.Unlock()
		return nil
	}
	p.feeds = on
	if on {
		p.order = s.r.sources.next()
	}
	action := s.electLocked()
	s.mu.Unlock()

	return action
}

var errNoInit = errors.New("a fragment before any init segment")

// feed takes one unit from the producer (§39.3): an init segment, or one
// fragment as it came.
func (s *source) feed(b []byte) {
	s.feedEpoch(nil, "", b)
}

func (s *source) feedEpoch(from feeder, epoch string, b []byte) {
	s.feedTimed(from, epoch, b, stamps{arrived: time.Now()})
}

// stamps are when a payload passed each point on its way here (§39.3):
// read and sent on the producer's clock, zero from a producer that predates
// them, and arrived on the relay's; producer is who sent it, the producer
// host's actor, so one host's uplink is told from another's.
type stamps struct {
	read, sent, arrived time.Time
	producer            string
}

// measure records the producer's queue (t2 - t1) and the uplink (t3 - t2)
// of an accepted payload. The uplink is across two clocks: one that comes
// out below zero is counted as skewed rather than measured.
func (m *metrics) measure(st stamps) {
	if m == nil || st.read.IsZero() || st.sent.IsZero() {
		return
	}
	ctx := context.Background()
	by := metric.WithAttributes(attribute.String("producer", st.producer))
	m.producerQueue.Record(ctx, ms(st.sent.Sub(st.read)), by)
	if up := st.arrived.Sub(st.sent); up >= 0 {
		m.uplink.Record(ctx, ms(up), by)
	} else {
		m.skewed.Add(ctx, 1, by)
	}
}

// ms is a duration as fractional milliseconds, as the histograms take it.
func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (s *source) feedTimed(from feeder, epoch string, b []byte, st stamps) {
	s.r.m.ingress.Add(context.Background(), int64(len(b)))
	now := st.arrived
	s.mu.Lock()
	if from != nil && s.feeder != from || s.stopped || s.managed && (s.epochDenied || epoch == "" || epoch != s.epoch) || !s.managed && epoch != "" {
		s.mu.Unlock()
		return
	}
	s.r.m.measure(st)
	s.bytes += int64(len(b))
	if _, ok := fmp4.Find(b, "moov"); ok {
		init, err := fmp4.ParseInit(b)
		if err != nil {
			s.r.log.Warn("ingest", "source", s.id.String(), "err", err.Error())
			s.mu.Unlock()
			return
		}
		s.init = init
		s.initEpoch = epoch
		s.params = nil
		s.gop = nil
		if v := init.Video(); v != nil {
			s.params = v.ParamSets()
		}
		// A new stream: what came before it does not join what follows.
		s.ring.reset()
		s.seq = 0
		s.restartPacing()
		s.armIdleStopLocked()
		s.mu.Unlock()
		return
	}
	if s.init == nil || s.initEpoch != epoch {
		s.r.log.Warn("ingest", "source", s.id.String(), "err", errNoInit.Error())
		s.mu.Unlock()
		return
	}
	frag, err := fmp4.ParseFragment(b, s.init)
	if err != nil {
		s.r.log.Warn("ingest", "source", s.id.String(), "err", err.Error())
		s.mu.Unlock()
		return
	}
	torn := s.seq != 0 && frag.Seq != s.seq+1
	s.seq = frag.Seq
	// The windows are held to their budget as this one gathers a chunk, not
	// at every frame.
	enforce := false
	if s.window > 0 {
		// The recent window (§39.4): the fragments as they came, the
		// keys to start from, and the tears to start after.
		key := frag.Key(s.init)
		off, began := s.ring.add(b, now, key)
		enforce = began
		if torn {
			s.ring.tear(off)
		}
		if v := frag.Video(s.init); v != nil {
			if key {
				s.ring.key(off, v.Time, now)
			}
			s.ring.unit(v.Time + v.Duration())
		}
		s.ring.trim(now.Add(-s.window))
	}
	s.fanOut(frag, st)
	s.mu.Unlock()
	if enforce {
		s.r.sources.enforce()
	}
}

// recent is the recent window from the oldest keyframe that came within
// `since` of now (the whole window when zero), as one fragmented MP4 with
// the init segment first, with when that keyframe came and how long the
// window from it is (§39.4).
func (s *source) recent(since time.Duration) ([]byte, time.Time, float64, bool) {
	return s.recentEpoch(since, "", false)
}

func (s *source) recentEpoch(since time.Duration, epoch string, enforce bool) ([]byte, time.Time, float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if enforce && !s.viewEpochLocked(epoch) {
		return nil, time.Time{}, 0, false
	}
	if s.init == nil {
		return nil, time.Time{}, 0, false
	}
	var from time.Time
	if since > 0 {
		from = time.Now().Add(-since)
	}
	k, ok := s.ring.start(from)
	if !ok {
		return nil, time.Time{}, 0, false
	}
	var scale int64
	if v := s.init.Video(); v != nil {
		scale = int64(v.Timescale)
	}

	return s.ring.snapshot(k, s.init.Bytes), k.at, s.ring.seconds(k, scale), true
}

// fanOut takes a fragment's samples, each with when it plays, to be sent
// to the viewers when that comes (pace.go), each carrying the fragment's
// stamps; with the lock held.
func (s *source) fanOut(frag *fmp4.Fragment, st stamps) {
	var out []pacedSample
	if opus := s.init.Opus(); opus != nil {
		if tr := frag.Traf(opus.ID); tr != nil {
			t := ticks64(tr.Time, opus.Timescale)
			for _, sm := range tr.Samples {
				d := ticks(sm.Duration, opus.Timescale, 20*time.Millisecond)
				out = append(out, pacedSample{media: t, audio: true, data: frag.Bytes[sm.Off : sm.Off+sm.Size], d: d})
				t += d
			}
		}
	}
	if video := s.init.Video(); video != nil {
		if tr := frag.Traf(video.ID); tr != nil {
			n := video.LengthSize()
			t := ticks64(tr.Time, video.Timescale)
			for _, sm := range tr.Samples {
				raw := frag.Bytes[sm.Off : sm.Off+sm.Size]
				key := video.SampleKey(raw, sm)
				data := fmp4.AnnexB(raw, n)
				if key && len(s.params) > 0 {
					data = append(append([]byte(nil), s.params...), data...)
				}
				d := ticks(sm.Duration, video.Timescale, fallbackDuration)
				out = append(out, pacedSample{media: t, key: key, data: data, d: d, st: st})
				t += d
			}
		}
	}
	s.pace(out)
}

// fallbackDuration is a frame's duration when the stream does not say.
const fallbackDuration = 40 * time.Millisecond

// ticks64 is a decode time in a track's timescale as time.
func ticks64(n int64, timescale uint32) time.Duration {
	if timescale == 0 {
		return 0
	}

	ts := int64(timescale)
	// Whole seconds first: a stream's decode time in 90 kHz ticks times a
	// nanosecond's second overflows in about a day.
	return time.Duration(n/ts)*time.Second + time.Duration(n%ts)*time.Second/time.Duration(ts)
}

// ticks is a duration in a track's timescale as time, or the fallback
// when the stream does not say.
func ticks(n uint32, timescale uint32, fallback time.Duration) time.Duration {
	if n == 0 || timescale == 0 {
		return fallback
	}

	return time.Duration(n) * time.Second / time.Duration(timescale)
}

// addViewer starts the feed when this is the first viewer. The viewer is
// joining until its connection is up and catchUp hands it the current
// group of pictures, so it starts at once (§39.4); before then nothing
// sent to it could arrive.
func (s *source) addViewer(key string, v sink) {
	s.addViewerEpoch(key, v, "", 0, false)
}

func (s *source) addViewerEpoch(key string, v sink, epoch string, sequence int64, enforce bool) bool {
	s.mu.Lock()
	if enforce && (!s.viewEpochLocked(epoch) || s.epochSequence != sequence) {
		s.mu.Unlock()
		return false
	}
	s.viewers[key] = v
	s.joining[key] = true
	if s.idle != nil {
		s.idle.Stop()
		s.idle = nil
	}
	f := s.feeder
	first := !s.started && f != nil
	if first {
		s.started = true
	}
	s.mu.Unlock()

	if first {
		f.start(s.id)
	}
	return true
}

// removeViewer stops the feed relay_idle_stop after the last viewer left,
// which absorbs a page reload (§39.3); a source fed under `always` is
// never stopped for want of viewers.
func (s *source) removeViewer(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.viewers, key)
	delete(s.joining, key)
	delete(s.catching, key)
	s.armIdleStopLocked()
}

func (s *source) armIdleStopLocked() {
	if len(s.viewers) > 0 || !s.started || s.always {
		return
	}
	if s.idle != nil {
		s.idle.Stop()
	}
	wait := s.r.cfg.IdleStop
	if wait <= 0 {
		wait = 10 * time.Second
	}
	wake := s.paceWake
	s.idle = time.AfterFunc(wait, func() {
		s.mu.Lock()
		if s.paceWake != wake || len(s.viewers) > 0 || !s.started || s.always {
			s.mu.Unlock()
			return
		}
		s.started = false
		f := s.feeder
		s.gop = nil
		s.mu.Unlock()
		if f != nil {
			f.stop(s.id)
		}
	})
}

// Catching up (§39.4). A joining viewer is handed the group of pictures
// since the last keyframe, as old as that keyframe: up to two seconds of a
// camera that sends one every two, and up to twelve, measured, of cameras
// whose smart codec spaces them so (#244). At a fixed three times real time
// the twelve took six seconds to catch up. Each sample of the group now
// follows the one before by its duration over catchUpSpeed or its bytes at
// catchUpRate, whichever is longer, and never by more than its duration
// over catchUpFloor: a quiet scene's group, small frames mostly, catches
// up at twelve times real time, a second for twelve; a busy one is held to
// catchUpRate on the viewer's link, and to the three it had at the least.
const (
	catchUpSpeed = 12
	catchUpFloor = 3
	// catchUpRate is in bits a second: four times a 4 Mbps camera's.
	catchUpRate = 16_000_000
)

// catchUpGap is how long after the sample before it a catching-up viewer is
// sent sm.
func catchUpGap(sm sample) time.Duration {
	byRate := time.Duration(int64(len(sm.data)) * 8 * int64(time.Second) / catchUpRate)
	return min(sm.d/catchUpFloor, max(sm.d/catchUpSpeed, byRate))
}

// owed is what a catching-up viewer is still to be sent, in order.
type owed struct {
	samples []sample
	// since is when the viewer's catch-up began.
	since time.Time
}

// catchUp hands a joining viewer whose connection came up the group of
// pictures, and from then on what the pacer sends. The keyframe goes at
// once, with the lock held, so the picture comes up as fast as it did; the
// rest of the group, and what the pacer releases meanwhile, goes from a
// queue of the viewer's own at catchUpSpeed times real time until it is
// empty, the viewer at the live edge. A frame is either in that queue or
// sent after it, never both: one sent twice, or one of the live edge in
// the middle of the group, breaks the picture until the next keyframe. A
// group sent at once, as it was, is up to a megabyte in a few
// milliseconds, more than a socket's receive buffer of the kernel's
// default size holds.
func (s *source) catchUp(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.viewers[key]
	if !ok || !s.joining[key] {
		return
	}
	delete(s.joining, key)
	if len(s.gop) == 0 {
		return
	}
	first := s.gop[0]
	first.owed = true
	v.write(first)
	if len(s.gop) == 1 {
		return
	}
	o := &owed{samples: slices.Clone(s.gop[1:]), since: time.Now()}
	s.catching[key] = o
	go s.runCatchUp(key, v, o, catchUpGap(s.gop[0]), s.paceWake)
}

// runCatchUp sends a catching-up viewer what it is owed, each sample the
// catchUpGap of the one before it after it, the first `first` after the
// keyframe, and ends when the queue is empty or the viewer left. Each
// sample is written with the lock held, so the pacer sends the viewer
// nothing until the last owed one is out.
func (s *source) runCatchUp(key string, v sink, o *owed, first time.Duration, wake <-chan struct{}) {
	next := time.Now().Add(first)
	for {
		if wait := time.Until(next); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-wake:
				timer.Stop()
				return
			}
		}
		s.mu.Lock()
		if s.catching[key] != o {
			s.mu.Unlock()
			return
		}
		if len(o.samples) == 0 {
			delete(s.catching, key)
			s.mu.Unlock()
			if s.r.m != nil {
				s.r.m.catchUp.Record(context.Background(), float64(time.Since(o.since).Microseconds())/1000)
			}
			return
		}
		sm := o.samples[0]
		o.samples = o.samples[1:]
		sm.owed = true
		v.write(sm)
		s.mu.Unlock()
		next = next.Add(catchUpGap(sm))
	}
}

// h265 says the source's video is H.265, once its init segment came.
func (s *source) h265() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.init == nil {
		return false
	}
	v := s.init.Video()

	return v != nil && v.H265()
}

// ---- the registry ---------------------------------------------------------

type sources struct {
	r    *Relay
	mu   sync.Mutex
	byId map[pdid.Id]*source
	// producers counts attached producer streams.
	producers int
	// order is the counter publishers are ordered by (publisher.order).
	order atomic.Uint64
}

// next is the next publisher order: larger than every one before it.
func (ss *sources) next() uint64 { return ss.order.Add(1) }

func newSources(r *Relay) *sources { return &sources{r: r, byId: map[pdid.Id]*source{}} }

func (ss *sources) get(id pdid.Id) *source {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	s := ss.byId[id]
	if s == nil {
		s = newSource(ss.r, id)
		ss.byId[id] = s
	}

	return s
}

func (ss *sources) attached(delta int) {
	ss.mu.Lock()
	ss.producers += delta
	ss.mu.Unlock()
}

// status is what the heartbeat reports (§39.2).
func (ss *sources) status() *api.RelayStatus {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	st := api.RelayStatus_builder{AttachedProducers: int32(ss.producers)}
	var active, viewers int32
	var ingress int64
	for _, s := range ss.byId {
		s.mu.Lock()
		if s.started {
			active++
		}
		viewers += int32(len(s.viewers))
		ingress += s.bytes
		s.mu.Unlock()
	}
	st.ActiveSources = active
	st.Viewers = viewers
	st.IngressBytes = ingress
	st.RewindBytes = ss.held()
	st.RewindBudget = ss.r.cfg.RewindBudget
	// A satellite may feed a producer's sources here (§39.3): the CP gives
	// satellites feed tokens for this relay.
	st.SatelliteFeeders = true

	return st.Build()
}

// held is the bytes the recent windows hold together; with the registry
// locked.
func (ss *sources) held() int64 {
	var n int64
	for _, s := range ss.byId {
		s.mu.Lock()
		n += s.ring.bytes
		s.mu.Unlock()
	}

	return n
}

// enforce keeps the recent windows together within the budget (§39.5):
// over it, the largest window loses its oldest bytes, until they fit.
func (ss *sources) enforce() {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	budget := ss.r.cfg.RewindBudget
	if budget <= 0 {
		return
	}
	for range 64 {
		over := ss.held() - budget
		if over <= 0 {
			return
		}
		var largest *source
		var most int64
		for _, s := range ss.byId {
			s.mu.Lock()
			if s.ring.bytes > most {
				largest, most = s, s.ring.bytes
			}
			s.mu.Unlock()
		}
		if largest == nil {
			return
		}
		largest.mu.Lock()
		largest.ring.evict(min(over, most))
		largest.mu.Unlock()
	}
}

// viewerCount is how many sessions are open, and how many for one actor.
func (ss *sources) viewerCount(actor string) (total, mine int) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	for _, s := range ss.byId {
		s.mu.Lock()
		for key := range s.viewers {
			total++
			if actorOf(key) == actor {
				mine++
			}
		}
		s.mu.Unlock()
	}

	return total, mine
}
