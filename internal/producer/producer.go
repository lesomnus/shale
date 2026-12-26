package producer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lesomnus/z"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/internal/fmp4"
	"github.com/lesomnus/shale/internal/h3"
	"github.com/lesomnus/shale/internal/hostagent"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/token"
	"github.com/lesomnus/shale/server/core"
	catalog "github.com/lesomnus/shale/source"
)

// DomProducer is the domain byte of a Producer (§35.3).
const DomProducer pdid.Domain = 22

// Config is a producer's own settings (§36.1, producer scope).
type Config struct {
	StateDir string
	Cp       string
	CaHash   string
	Dev      bool
	Tenant   string
	// HardwareId overrides the machine's identity (§33.4): for a test that
	// runs several producers on one machine.
	HardwareId string

	Sources []SourceConfig
	// A provider factory is opened only after machine authentication and Set
	// adoption. Direct providers support embedded/static/in-process callers.
	SourceProvider        catalog.Provider
	SourceProviderFactory func(context.Context, SourceSession) (catalog.Provider, error)
	ApplyController       catalog.ApplyController
	ApplyObserver         catalog.ApplyObserver
	// DrainTimeout bounds a stopped incarnation's FIFO upload drain. Its RAM
	// remains charged until stored or explicitly counted lost; default two minutes.
	DrainTimeout time.Duration
	Ffmpeg       string
	Ffprobe      string
	AuthProvider camera.AuthProvider
	// Opened after machine authentication and Set adoption. A failure never
	// selects another credential provider implicitly.
	AuthProviderFactory func(context.Context, SourceSession) (camera.AuthProvider, error)
	OnvifInspector      camera.Inspector
	MediaVerifier       camera.MediaVerifier
	// Gst is gst-launch, for the sources captured through GStreamer
	// (§38.3); `gst-launch-1.0` on PATH by default.
	Gst string
	// Push is the listener pushed sources are written to (§38.9),
	// `unix:/path` or `tcp://host:port`; PushIdle how long a pushed
	// stream may carry nothing before its segment closes (30 s).
	Push     string
	PushIdle time.Duration
	// Audio is the audio of every source that says nothing of its own
	// (§38.3): the cameras a catalog hands this producer, whose
	// specifications carry no audio, and configured sources without an
	// `audio`. Only `codec: none`, which records no sound; nil records
	// each camera's own audio, as before.
	Audio *AudioConfig

	Mode              api.UploadMode
	Retain            string
	SegmentDuration   time.Duration
	IdleTimeout       time.Duration
	AbandonTimeout    time.Duration
	AllocationHorizon time.Duration
	Upload            UploadConfig
	// Uplink bounds the sum of the ceilings × 1.2 (§38.5); 0 is none.
	Uplink int64
	// Buffer is the RAM budget for segments not yet stored (§16).
	Buffer            int64
	HeartbeatInterval time.Duration
	// MediaSettle is how long a managed capture's media holds one state before
	// it is reported, a minute by default; MediaRepeat is how often a report
	// that something is wrong is made again, five minutes by default
	// (docs/producer-lifecycle.md, "Media health").
	MediaSettle, MediaRepeat time.Duration

	// Now is the producer's clock for the times it stamps (§10, §38.2);
	// nil is time.Now. Tests skew it.
	Now func() time.Time
	// Network is the interfaces it reports (§34.10); the machine's when nil.
	// Tests replace it.
	Network func() []*api.HostInterface

	Log *slog.Logger
}

// Stats is what the producer counted since it started, for tests and
// diagnostics: segments stored, lost, and cut short at a node's offset
// under `retain: written`, or handed off to the satellite under `retain:
// accepted`; live batches dropped (§16, §12.2, §39.6, §41.9).
type Stats struct {
	Stored    int64
	Lost      int64
	LostBytes int64
	Cut       int64
	// HandedOff is the segments the satellite took whole under `retain:
	// accepted`, and HandedOffBytes their bytes, which the producer let go
	// before any node had them; Passed the requests the satellite passed
	// through rather than took (§41.9).
	HandedOff      int64
	HandedOffBytes int64
	Passed         int64
	LiveDropped    int64
	// LiveTranscodes is the live helpers running (§38.7).
	LiveTranscodes int64
	// LiveSent is the bytes the producer's own tee handed the relay, every
	// source together; a source a satellite feeds adds none (§41.8).
	LiveSent int64
	// Held is the bytes of unstored segments in RAM, what the budget
	// counts (§16); Released the bytes of those segments a node reported
	// durable and `retain: written` let go (§12.2).
	Held     int64
	Released int64
}

// Stats sums the counters over every source.
func (p *Producer) Stats() Stats {
	sources, st := p.accountedSources()
	for _, s := range sources {
		s.mu.Lock()
		st.Stored += s.stored
		st.Lost += s.lost
		st.LostBytes += s.lostBytes
		st.Cut += s.cut
		st.HandedOff += s.handedOff
		st.HandedOffBytes += s.handedOffBytes
		for _, seg := range s.pending {
			st.Held += seg.Held()
			st.Released += seg.Released()
		}
		s.mu.Unlock()
	}
	if p.satellite != nil {
		st.Passed = p.satellite.passedTotal.Load()
	}
	p.relay.mu.Lock()
	st.LiveDropped = p.relay.dropped
	for _, t := range p.relay.active {
		if t.h != nil {
			st.LiveTranscodes++
		}
	}
	for _, n := range p.relay.sent {
		st.LiveSent += n
	}
	p.relay.mu.Unlock()

	return st
}

// LiveSent is the bytes of a source the producer's own tee handed the
// relay since it started: none while a satellite feeds it (§41.8).
func (p *Producer) LiveSent(alias string) int64 {
	s := p.sourceByAlias(alias)
	if s == nil || s.row == nil {
		return 0
	}
	id, err := pdid.From(s.row.GetId())
	if err != nil {
		return 0
	}
	p.relay.mu.Lock()
	defer p.relay.mu.Unlock()

	return p.relay.sent[id]
}

// LiveHanded are the sources whose live the producer hands its satellite
// now, by alias (§41.8).
func (p *Producer) LiveHanded() []string {
	var out []string
	for _, id := range p.satellite.Handed() {
		for _, s := range p.activeSources() {
			if s.row != nil && string(s.row.GetId()) == string(id) {
				out = append(out, s.cfg.Alias)
			}
		}
	}

	return out
}

// now is the producer's clock.
func (p *Producer) now() time.Time {
	if p.cfg.Now != nil {
		return p.cfg.Now()
	}

	return time.Now()
}

func (c *Config) defaults() {
	if c.Ffmpeg == "" {
		c.Ffmpeg = "ffmpeg"
	}
	if c.Buffer == 0 {
		c.Buffer = 512 << 20
	}
	if c.MediaSettle == 0 {
		c.MediaSettle = time.Minute
	}
	if c.MediaRepeat == 0 {
		c.MediaRepeat = 5 * time.Minute
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 30 * time.Second
	}
	if c.DrainTimeout == 0 {
		c.DrainTimeout = 2 * time.Minute
	}
	if c.Mode == api.UploadMode_UPLOAD_MODE_UNSPECIFIED {
		c.Mode = api.UploadMode_UPLOAD_MODE_LIVE
	}
	if c.Retain == "" {
		c.Retain = RetainCommitted
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
}

// The `retain` policies (§12.2): what of a live segment stays in RAM.
const (
	// RetainCommitted keeps the whole segment until the node's 201.
	RetainCommitted = "committed"
	// RetainWritten keeps what is above the offset the node last reported
	// durable; the segment can then end early, but never move (§12.2).
	RetainWritten = "written"
	// RetainAccepted keeps what the satellite has not said it holds: the
	// satellite delivers the segment itself (§41.9). Without a satellite it
	// is RetainCommitted.
	RetainAccepted = "accepted"
)

// Producer is one producer process.
type Producer struct {
	// budgetMu is one look at the RAM budget at a time (enforceBudget).
	budgetMu sync.Mutex

	cfg   Config
	log   *slog.Logger
	agent *hostagent.Agent
	// began is when this process's producer was made: it has no segment from
	// before, which it tells the CP as it allocates (§12.1).
	began time.Time
	// conn is the connection to the CP, which the heartbeat replaces when
	// the certificate is renewed (§33.5) while every loop calls on it: they
	// call through cp, on the connection there is at each call.
	conn atomic.Pointer[grpc.ClientConn]
	// id is the row the producer started as; joining again may make it
	// another one's (agent.Id), for the same set and sources (resume).
	id pdid.Id
	// admission is why cameras the catalog names wait, nil when none do;
	// the heartbeat reports it (§38.5).
	admission atomic.Pointer[api.AdmissionWait]

	set             *api.Set
	sourcesMu       sync.RWMutex
	members         int
	sources         map[string]*source
	order           []*source
	draining        map[*source]bool
	retired         Stats
	catalog         catalog.Provider
	factoryProvider catalog.Provider
	initialCatalog  catalog.Snapshot
	initialSpecs    map[string]catalog.Spec
	loading         atomic.Bool
	renewing        atomic.Bool
	heartbeatWake   chan struct{}

	uploader *Uploader
	relay    *relayLink
	// satellite is the satellite uploads go through, where
	// `upload_via` says (§41.5).
	satellite *SatelliteLink
	m         *metrics
	// push is the listener pushed sources are written to; nil when no
	// source is pushed (§38.9).
	push *Push

	// negotiating holds negotiations to one at a time: the allocations, the
	// heartbeat and the ticks each start one when they have a reason to
	// (§12.6, §38.5).
	negotiating sync.Mutex
	// mu guards terms, which a negotiation writes while the capture loops,
	// the allocations and the heartbeat read them.
	mu    sync.Mutex
	terms terms

	// Ready is closed after authenticated control loops start. The Producer may
	// remain idle with no approved sources; media readiness requires real proof.
	Ready chan struct{}
}

// terms are what the last negotiation settled (§12.6): the profile version
// it was made at, the upload mode, and the link the mode is part of; the
// configured mode until the first.
type terms struct {
	version int64
	mode    api.UploadMode
	link    *api.LinkProfile
}

// agreed is what the last negotiation settled.
func (p *Producer) agreed() terms {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.terms
}

// cp is the connection to the CP as it is at each call.
func (p *Producer) cp() grpc.ClientConnInterface { return currentConn{&p.conn} }

// currentConn calls on whichever connection the pointer holds at the call.
type currentConn struct {
	p *atomic.Pointer[grpc.ClientConn]
}

func (c currentConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return c.p.Load().Invoke(ctx, method, args, reply, opts...)
}

func (c currentConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return c.p.Load().NewStream(ctx, desc, method, opts...)
}

// input is what the heartbeat asks of where a source's bytes come from: a
// capture process, or the listener a process pushes to.
type input interface {
	Up() bool
	Restarts() int64
	LastError() string
}

// source is one camera's state.
type source struct {
	cfg             SourceConfig
	row             *api.Source
	spec            *catalog.Spec
	catalogRevision catalog.Revision
	runtime         *sourceRuntime
	// capture runs the source's capture process; push is the source's side
	// of the listener when a process on the host writes the stream (§38.9),
	// and capture is nil then. Both are made with the producer and never
	// change: the heartbeat asks them how the input is doing (§38.6) while
	// they run.
	capture *Capture
	push    *pushSource
	// prefix is a raw source's last prefix frame, what its laminae start
	// with (§38.9), kept across streams.
	prefix []byte
	// dark is the source's dark-scene state when it has an `idle:`
	// (§38.10); nil otherwise.
	dark *darkTracker

	mu sync.Mutex
	// ticket belongs to the current capture process, never to an old RAM queue.
	ticket                                    catalog.ApplyTicket
	applicationMu                             sync.Mutex
	usedCredential                            *catalog.CredentialRef
	proof                                     *catalog.AppliedProof
	proofWake                                 chan struct{}
	proofNotified, acknowledged, attemptEnded bool
	// media is the current ticket's media health (source_media.go).
	media              mediaWatch
	stopReason         catalog.StopReason
	pendingIntent      string
	pendingApplication catalog.Application
	// cutter cuts the stream being read, a new one for every stream. The
	// capture loop makes it and is the only one to feed it; the heartbeat
	// and the stall watch read its counters from goroutines of their own
	// (§38.6), so it is set and read under mu.
	cutter          *Cutter
	profile         *api.SegmentProfile
	sched           Schedule
	ceiling         int64
	inferredCeiling int64
	// allocs is each slot's allocation fetched ahead, which is the slot's
	// first segment's (§12.1).
	allocs map[int64]*api.Allocation
	// taken is the laminae the source's segments were handed, by id, in
	// the slot of the segment finished last and after. A lamina is one
	// segment's (§12.1, §15), and the CP answers a PENDING lamina again,
	// with fresh tokens, until its commit reaches it: a slot's allocation
	// fetched ahead, or an answer, can name a lamina an earlier segment of
	// the slot has. That one is at the lamina's key, complete, and the node
	// answers another upload there as a retry of it: the later segment is
	// counted stored, and lost.
	taken   map[string]handed
	pending []*Segment
	wake    chan struct{}
	// lastObj is the lamina of the segment finished last, which the next
	// segment's allocation names as `after` (§15). headObj is the lamina
	// the head of the queue was handed, kept when headAlloc, the allocation
	// it is being uploaded with, is let go for fresh attempts (§13, §16).
	// head counts the segments that were the head: only the head is handed
	// a lamina, so it is what taken knows a segment by, and holds none of
	// its bytes.
	lastObj   []byte
	headObj   []byte
	headAlloc *api.Allocation
	head      int64
	// abort ends what the uploader is doing for the head, for the RAM
	// budget to give it up while it is being sent (§16).
	abort context.CancelFunc

	// Per-second accounting for the heartbeat (§38.5, §38.6).
	secBytes  [60]int64
	secFrames [60]int64
	secIdx    int
	lastTick  time.Time
	atCap     int64
	episodes  int64
	seconds   int64
	run       int64
	dropped   int64
	lost      int64
	lostBytes int64
	stored    int64
	cut       int64
	skipped   int64
	// handedOff and handedOffBytes count the segments the satellite took
	// whole under `retain: accepted` (§41.9).
	handedOff      int64
	handedOffBytes int64
	lastReport     time.Time
	raise          bool
	// retune says the CP agreed a ceiling other than the one proposed:
	// auto_raise raised it, or the set's total or the policy held it down.
	// The encoder takes it at the next segment boundary (§38.5). A raise
	// the producer proposes itself after an early cut waits for the
	// encoder's next start: the declaration was wrong, not the encoder, and
	// an encoder given more spends more.
	retune bool
}

// New prepares a producer; Run does the work.
func New(cfg Config) (*Producer, error) {
	cfg.defaults()
	if cfg.SourceProvider != nil && cfg.SourceProviderFactory != nil {
		return nil, catalog.ErrInvalid
	}
	if cfg.AuthProvider != nil && cfg.AuthProviderFactory != nil {
		return nil, camera.ErrInvalid
	}
	if (cfg.SourceProvider != nil || cfg.SourceProviderFactory != nil) && len(cfg.Sources) != 0 {
		return nil, errors.New("source provider and local sources must be selected explicitly")
	}
	if len(cfg.Sources) == 0 && cfg.SourceProvider == nil && cfg.SourceProviderFactory == nil {
		return nil, errors.New("no sources configured")
	}
	if cfg.Retain != RetainCommitted && cfg.Retain != RetainWritten && cfg.Retain != RetainAccepted {
		return nil, fmt.Errorf("retain: %q is not %s, %s or %s", cfg.Retain, RetainCommitted, RetainWritten, RetainAccepted)
	}
	if cfg.DrainTimeout < 0 || cfg.DrainTimeout > 5*time.Minute {
		return nil, errors.New("source drain timeout must be between zero and five minutes")
	}
	if err := checkDefaultAudio(cfg.Audio); err != nil {
		return nil, err
	}
	p := &Producer{cfg: cfg, began: time.Now(), log: cfg.Log, sources: map[string]*source{}, terms: terms{mode: cfg.Mode}, Ready: make(chan struct{}), heartbeatWake: make(chan struct{}, 1)}
	p.relay = newRelayLink(p)
	p.satellite = NewSatelliteLink(cfg.Upload.Via, cfg.Dev, cfg.Log)
	p.satellite.retain = cfg.Retain
	if cfg.Retain == RetainAccepted && !p.satellite.wanted() {
		// Said once: the bytes are the producer's until the node's 201.
		cfg.Log.Info("retain: accepted takes a satellite, and upload_via is direct: segments go as under committed")
	}
	p.satellite.SetLiveFeed(cfg.Upload.LiveFeed)
	p.satellite.wake = func() {
		// The CP's answer names the satellite to use now, or none.
		select {
		case p.heartbeatWake <- struct{}{}:
		default:
		}
	}
	p.m = newMetrics(context.Background())
	p.agent = &hostagent.Agent{Kind: DomProducer, Store: pki.Store{Dir: cfg.StateDir}, Cp: cfg.Cp, CaHash: cfg.CaHash, Dev: cfg.Dev, HardwareId: cfg.HardwareId, Log: cfg.Log, Network: cfg.Network}
	if err := p.configureSources(cfg.Sources); err != nil {
		return nil, err
	}

	return p, nil
}

// configureSources is initial construction only; dynamic reconciliation belongs
// to the per-source lifecycle. No capture goroutines have started here.
func (p *Producer) configureSources(sources []SourceConfig) error {
	p.sourcesMu.Lock()
	p.sources, p.order, p.push = map[string]*source{}, nil, nil
	p.sourcesMu.Unlock()
	for _, sc := range sources {
		v, err := p.sourceFor(sc)
		if err != nil {
			return err
		}
		if err := p.installSource(v); err != nil {
			return err
		}
	}
	return nil
}

// checkDefaultAudio refuses a producer-wide audio that is anything but
// none: a microphone is one source's, and a codec that encodes or copies
// sound is a choice each source makes for itself (§38.3).
func checkDefaultAudio(a *AudioConfig) error {
	if a == nil {
		return nil
	}
	if a.Device != "" || a.Bitrate != 0 || strings.ToLower(strings.TrimSpace(a.Codec)) != "none" {
		return errors.New("producer.audio takes only codec: none, to record no sound from the sources that say nothing of their audio; a microphone or another codec is a source's own audio")
	}

	return nil
}

// withAudio gives a source that says nothing of its audio the producer's.
func (p *Producer) withAudio(sc SourceConfig) SourceConfig {
	if sc.Audio == nil && p.cfg.Audio != nil {
		a := *p.cfg.Audio
		sc.Audio = &a
	}

	return sc
}

// sourceFor constructs an unpublished incarnation. No observer can see a
// partially validated configuration or a Source whose CP identity is unresolved.
func (p *Producer) sourceFor(sc SourceConfig) (*source, error) {
	cfg := p.cfg
	sc = p.withAudio(sc)
	if err := validateCameraInput(cfg, sc); err != nil {
		return nil, fmt.Errorf("source %s: %w", sc.Alias, err)
	}
	if sc.Alias == "" {
		return nil, errors.New("a source needs an alias")
	}

	if sc.Kind != "" && sc.Kind != KindMP4 && sc.Kind != KindRaw {
		return nil, fmt.Errorf("source %s: kind %q is neither %s nor %s", sc.Alias, sc.Kind, KindMP4, KindRaw)
	}
	if err := sc.checkGst(); err != nil {
		return nil, fmt.Errorf("source %s: %w", sc.Alias, err)
	}
	if f := sc.Fragment; f != 0 && (f < MinFragDuration || f > MaxFragDuration) {
		return nil, fmt.Errorf("fragment_duration %s is outside %s to %s", f, MinFragDuration, MaxFragDuration)
	}
	s := &source{cfg: sc, allocs: map[int64]*api.Allocation{}, taken: map[string]handed{}, wake: make(chan struct{}, 1), proofWake: make(chan struct{}, 1)}
	if sc.Input == InputPush {
		if cfg.Push == "" {
			return nil, fmt.Errorf("source %s is pushed, and producer.push names no listener", sc.Alias)
		}
		if p.push == nil {
			p.push = &Push{Addr: cfg.Push, Idle: cfg.PushIdle, Log: cfg.Log}
		}
		s.push = p.push.Add(sc.Alias)
	}
	if isDemo(sc.Input) {
		if _, err := demoOf(sc.Input); err != nil {
			return nil, fmt.Errorf("source %s: %w", sc.Alias, err)
		}
		switch sc.audioCodec() {
		case "", "aac", "opus", "none":
		default:
			return nil, fmt.Errorf("source %s: a demo source's sound is made here, so audio.codec is aac, opus or none, not %q", sc.Alias, sc.audioCodec())
		}
	}
	if sc.Kind == KindRaw {
		if sc.Input != InputPush {
			return nil, fmt.Errorf("source %s: a raw source is pushed (input: push)", sc.Alias)
		}
		if sc.MaxBitrate <= 0 {
			return nil, fmt.Errorf("source %s: a raw source declares max_bitrate; there is no camera mode to guess it from", sc.Alias)
		}
	}
	if sc.Idle != nil {
		// A copied stream is never decoded, so there is nothing to
		// measure; a `raw:` replay (tests) is fed its measurements.
		copied := !strings.HasPrefix(sc.Input, "raw:") && (sc.Format == "h264" || sc.Format == "h265" || sc.Encoder == "copy")
		if sc.Input == InputPush || sc.Command != "" || copied {
			return nil, fmt.Errorf("source %s: idle needs a source the producer encodes, to measure its frames (§38.10)", sc.Alias)
		}
		if sc.gstreamer() {
			p.log.Warn("idle under capture: gstreamer splits the capture pipeline for the measure, which has cost recordings frames on the Pi; not recommended there (docs/producer-bench.md)", "source", sc.Alias)
		}
		s.dark = newDarkTracker(sc.Idle.darkAfter(), p.now)
		s.dark.onChange = func(suppressed bool) { p.darkChanged(s, suppressed) }
	}
	if s.push == nil {
		s.capture = p.newCapture(s)
	}

	return s, nil
}

// Observe takes one line of a source's capture output, as the capture
// does for the process it runs (§38.10); exported so a test can be the
// process.
func (p *Producer) Observe(alias, line string) bool {
	s := p.sourceByAlias(alias)
	if s == nil || s.dark == nil {
		return false
	}

	return s.dark.observe(line)
}

// darkChanged is a source's scene going dark for good, or lit again: from
// here on its segments are skipped, or stored again from the one that is
// open (§38.10).
func (p *Producer) darkChanged(s *source, suppressed bool) {
	if suppressed {
		p.log.Info("dark: storing suspended", "source", s.cfg.Alias, "since", s.dark.Since())

		return
	}
	s.mu.Lock()
	for _, seg := range s.pending {
		seg.SetDark(false)
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
	p.log.Info("lit: storing resumed", "source", s.cfg.Alias)
}

// The ways a source reaches the producer (§38.1) that are not a capture
// process: a stream a process on the host pushes to the listener.
const InputPush = "push"

// A source's kind (§38.9): fragmented MP4, cut at keyframes, or raw
// frames, cut at frame boundaries.
const (
	KindMP4 = "mp4"
	KindRaw = "raw"
)

// Run joins, registers its sources, negotiates, and records until the
// context is done.
func (p *Producer) Run(ctx context.Context) error {
	if err := os.MkdirAll(p.cfg.StateDir, 0o700); err != nil {
		return err
	}
	p.m = newMetrics(ctx)
	if err := p.agent.Init(); err != nil {
		return err
	}

	if p.agent.MustJoin() {
		if _, err := p.agent.Admit(ctx, p.joinCall); err != nil {
			return err
		}
	}
	p.id = p.agent.Id()
	p.satellite.SetProducer(p.id)
	p.log.Info("producer", "id", p.id.String())
	if via := p.cfg.Upload.Via; via != "" && via != ViaDirect {
		p.log.Info("uploads: through a satellite where one is assigned", "via", string(via))
	}

	conn, err := p.agent.Dial(ctx)
	if err != nil {
		return err
	}
	p.conn.Store(conn)
	// The one there is by then: a renewal replaces it.
	defer func() { p.conn.Load().Close() }()

	if err := p.waitForSet(ctx); err != nil {
		return err
	}
	if err := p.initializeSources(ctx); err != nil {
		if p.cfg.SourceProvider == nil && p.cfg.SourceProviderFactory == nil {
			return err
		}
		p.log.Warn("source catalog awaiting initial authorized state", "code", status.Code(err).String())
	}

	p.uploader = &Uploader{Cfg: p.cfg.Upload, Laminae: api.NewLaminaServiceClient(p.cp()), Log: p.log, Mode: p.agreed().mode, Written: p.cfg.Retain == RetainWritten, Accepted: p.cfg.Retain == RetainAccepted, Satellite: p.satellite, Uptime: p.uptimeMs, m: p.m}
	if p.uploader.Cfg.Client == nil {
		// The data planes speak TLS from the same CA the producer pinned.
		hc, err := p.agent.HTTPClient()
		if err != nil {
			return err
		}
		// And HTTP/3 where `producer.http3` says (§35.6), with the same
		// roots and the same client certificate, both following the
		// bundle and the certificate held as TCP's do. Off, the client is
		// TCP's alone and no UDP socket is opened.
		if mode := p.cfg.Upload.HTTP3; mode != "" && mode != h3.Off {
			tr := h3.NewTransport(hc.Transport, p.agent.PeerTLSHeld(), mode, p.log)
			defer tr.Close()
			hc.Transport = tr
			p.log.Info("uploads: http3", "mode", string(mode))
		}
		p.uploader.Cfg.Client = hc
	}

	g, ctx := errgroup.WithContext(ctx)
	if p.push != nil {
		if err := p.push.Listen(); err != nil {
			return err
		}
		p.log.Info("push: listening", "addr", p.cfg.Push)
		g.Go(func() error { return p.push.Serve(ctx) })
	}
	g.Go(func() error { return p.sourceLifecycles(ctx) })
	g.Go(func() error { return p.allocations(ctx) })
	g.Go(func() error { return p.heartbeats(ctx) })
	g.Go(func() error { return p.ticks(ctx) })
	g.Go(func() error { return p.relay.run(ctx) })
	close(p.Ready)

	return g.Wait()
}

func (p *Producer) joinCall(ctx context.Context, conn *grpc.ClientConn, hj *api.HostJoin) (hostagent.Answer, error) {
	resp, err := api.NewProducerServiceClient(conn).Join(ctx, api.ProducerJoinRequest_builder{Host: hj, Tenant: p.cfg.Tenant, Interfaces: p.agent.Reachable()}.Build())
	if err != nil {
		return hostagent.Answer{}, err
	}

	return hostagent.Answer{JoinAnswer: resp.GetAnswer()}, nil
}

// waitForSet polls the producer's own row until an admin has adopted it
// for a set (§33.4).
func (p *Producer) waitForSet(ctx context.Context) error {
	said := false
	for {
		me, err := api.NewProducerServiceClient(p.cp()).Get(ctx, api.ProducerGetRequest_builder{
			Ref: api.ProducerRef_builder{Id: p.id.Bytes()}.Build(),
		}.Build())
		if err == nil && len(me.GetSet().GetId()) > 0 {
			set, err := api.NewSetServiceClient(p.cp()).Get(ctx, api.SetGetRequest_builder{
				Ref: api.SetRef_builder{Id: me.GetSet().GetId()}.Build(),
			}.Build())
			if err == nil {
				p.set = set
				p.log.Info("set", "alias", set.GetAlias())
				return nil
			}
		}
		p.agent.Answered(err)
		if p.agent.MustJoin() {
			if err := p.readmit(ctx); err != nil {
				return err
			}
			p.id = p.agent.Id()

			continue
		}
		if err != nil {
			p.log.Warn("producer row", "err", err.Error())
		} else if !said {
			p.log.Info("adopted for no set yet; waiting")
			said = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(hostagent.JoinInterval):
		}
	}
}

// readmit joins until the producer holds a certificate the CP takes
// (§33.4), and calls the CP with it from then on.
func (p *Producer) readmit(ctx context.Context) error {
	if _, err := p.agent.Admit(ctx, p.joinCall); err != nil {
		return err
	}
	p.satellite.SetProducer(p.agent.Id())

	return p.reconnect(ctx)
}

// reconnect has every call from here on made with the certificate held now.
// One still on the old connection ends with it, and is asked again.
func (p *Producer) reconnect(ctx context.Context) error {
	conn, err := p.agent.Dial(ctx)
	if err != nil {
		return err
	}
	p.conn.Swap(conn).Close()
	if p.uploader != nil && p.uploader.Cfg.Client != nil {
		// And the uploads' next connections present it: a satellite knows a
		// producer by the certificate the CP records (§41.3), and a request
		// under way goes on as it was let in.
		p.uploader.Cfg.Client.CloseIdleConnections()
	}

	return nil
}

// ErrReplaced ends Run when the producer joined again and what the CP has of
// it is not what it records for: a producer of another set, or a set or
// sources that are gone. It starts over, from the certificate it holds now.
var ErrReplaced = errors.New("the control plane has this producer under another set, or without its sources; starting over")

// resume goes on after joining again (§33.4). The captures went on and their
// segments wait in RAM (§16): with the set and the sources the producer
// started with still there, under its own row or a new one an operator
// adopted for the same set, they are uploaded. Otherwise ErrReplaced.
func (p *Producer) resume(ctx context.Context) error {
	me := p.agent.Id()
	for {
		same, err := p.recordsStill(ctx, me)
		if err == nil && same {
			p.log.Info("joined again; recording goes on", "id", me.String(), "held_bytes", p.heldBytes())

			return nil
		}
		if err == nil {
			p.log.Warn("joined again as a producer of other sources; what was recorded for the old ones is let go", "id", me.String(), "bytes", p.heldBytes())

			return ErrReplaced
		}
		p.log.Warn("producer row", "err", err.Error())
		p.agent.Answered(err)
		if p.agent.MustJoin() {
			return err // Refused again already: heartbeats joins once more.
		}
		if !sleep(ctx, time.Second) {
			return ctx.Err()
		}
	}
}

// recordsStill says whether the producer `me` is one of the set this
// process records for, whose every source is still there.
func (p *Producer) recordsStill(ctx context.Context, me pdid.Id) (bool, error) {
	if me != p.id && (p.cfg.SourceProvider != nil || p.cfg.SourceProviderFactory != nil) {
		// A catalog is assigned to a producer by its id.
		return false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	row, err := api.NewProducerServiceClient(p.cp()).Get(cctx, api.ProducerGetRequest_builder{
		Ref: api.ProducerRef_builder{Id: me.Bytes()}.Build(),
	}.Build())
	if err != nil {
		return false, err
	}
	if !bytes.Equal(row.GetSet().GetId(), p.set.GetId()) {
		return false, nil
	}
	for _, s := range p.activeSources() {
		_, err := api.NewSourceServiceClient(p.cp()).Get(cctx, api.SourceGetRequest_builder{
			Ref: api.SourceRef_builder{Id: s.row.GetId()}.Build(),
		}.Build())
		if status.Code(err) == codes.NotFound {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}

	return true, nil
}

// register makes sure every configured source exists in the set (§38.4).
func (p *Producer) register(ctx context.Context) error {
	for _, s := range p.stagedSources() {
		if err := p.refreshCeiling(ctx, s); err != nil {
			return err
		}
	}
	sources := api.NewSourceServiceClient(p.cp())
	byAlias := map[string]*api.Source{}
	after := ""
	for {
		vs, err := sources.List(ctx, api.SourceListRequest_builder{
			Filters: []*api.SourceFilter{api.SourceFilter_builder{Set: api.SetRef_builder{Id: p.set.GetId()}.Build()}.Build()},
			Size:    500, After: after,
		}.Build())
		if err != nil {
			return err
		}
		for _, v := range vs.GetItems() {
			byAlias[v.GetAlias()] = v
		}
		if vs.GetNext() == "" {
			break
		}
		after = vs.GetNext()
	}
	p.sourcesMu.Lock()
	p.members = len(byAlias)
	p.sourcesMu.Unlock()

	for _, s := range p.stagedSources() {
		if spec, ok := p.initialSpecs[s.cfg.Alias]; ok && spec.SourceID != "" {
			id, err := identifierSource(spec.SourceID)
			if err != nil {
				return err
			}
			v, err := sources.Get(ctx, api.SourceGetRequest_builder{Ref: api.SourceRef_builder{Id: id}.Build()}.Build())
			if err != nil {
				return err
			}
			if err := p.validateCatalogSource(s, v.GetId(), v.GetTenant().GetId(), v.GetSet().GetId(), v.GetAlias()); err != nil {
				return err
			}
			for key, want := range s.cfg.Labels {
				if v.GetLabels()[key] != want {
					return catalog.ErrConflict
				}
			}
			s.row = v
			continue
		}
		if v, ok := byAlias[s.cfg.Alias]; ok {
			for key, want := range s.cfg.Labels {
				if v.GetLabels()[key] != want {
					return fmt.Errorf("source %s binding label does not match existing Source", s.cfg.Alias)
				}
			}
			s.row = v
			continue
		}
		v, err := sources.Add(ctx, api.SourceAddRequest_builder{
			Tenant:  api.TenantRef_builder{Id: p.set.GetTenant().GetId()}.Build(),
			Alias:   s.cfg.Alias,
			Labels:  s.cfg.Labels,
			Name:    s.cfg.Name,
			Set:     api.SetRef_builder{Id: p.set.GetId()}.Build(),
			Zone:    s.cfg.Zone,
			Profile: api.SegmentProfile_builder{MaxBitrate: p.startingCeiling(s)}.Build(),
		}.Build())
		if err != nil {
			return fmt.Errorf("register source %s: %w", s.cfg.Alias, err)
		}
		p.log.Info("registered source", "alias", v.GetAlias(), "ordinal", v.GetOrdinal())
		s.row = v
		p.sourcesMu.Lock()
		p.members++
		p.sourcesMu.Unlock()
	}

	return nil
}

// startingCeiling is the declared ceiling or the table of §38.5.
func (p *Producer) startingCeiling(s *source) int64 {
	if s.cfg.MaxBitrate > 0 {
		return s.cfg.MaxBitrate
	}

	s.mu.Lock()
	inferred := s.inferredCeiling
	s.mu.Unlock()
	if inferred > 0 {
		return inferred
	}
	return StartingCeiling(s.cfg.Size, s.cfg.Fps, s.cfg.Format)
}

// negotiate proposes the profile and applies what was agreed (§12.6).
func (p *Producer) negotiate(ctx context.Context) error {
	p.negotiating.Lock()
	defer p.negotiating.Unlock()
	if p.loading.Load() {
		return nil
	}
	return p.negotiateSourcesLocked(ctx, p.activeSources(), p.acceptedCatalog(), false)
}

// Profile versions are monotonic CP counters. A heartbeat/allocation response
// can arrive after a newer negotiation, or become stale while awaiting this
// lock. Only a hint still newer than the latest agreement can start an RPC.
func (p *Producer) negotiateNewer(ctx context.Context, version int64) error {
	// A monotonic agreement cannot make a non-newer hint useful later. Avoid
	// delaying routine reports and old FIFO allocations behind a slow RPC.
	if version <= 0 || version <= p.agreed().version {
		return nil
	}
	p.negotiating.Lock()
	defer p.negotiating.Unlock()
	if p.loading.Load() || version <= 0 || version <= p.agreed().version {
		return nil
	}
	// Select current capture/catalog state after the fence, not before waiting
	// behind a lifecycle negotiation that can replace either snapshot.
	return p.negotiateSourcesLocked(ctx, p.activeSources(), p.acceptedCatalog(), false)
}

func (p *Producer) negotiateSources(ctx context.Context, sources []*source, snapshot catalog.Snapshot, preview bool) error {
	p.negotiating.Lock()
	defer p.negotiating.Unlock()
	return p.negotiateSourcesLocked(ctx, sources, snapshot, preview)
}

func (p *Producer) negotiateSourcesLocked(ctx context.Context, sources []*source, snapshot catalog.Snapshot, preview bool) error {
	var proposals []*api.SourceProposal
	var total int64
	// proposed is each source's proposed ceiling, by Source id.
	proposed := map[string]int64{}
	for _, s := range sources {
		if err := p.refreshCeiling(ctx, s); err != nil {
			return refused(api.AdmissionWaitReason_ADMISSION_WAIT_REASON_CEILING, 0, 0, err)
		}
		s.mu.Lock()
		ceiling, raise := s.ceiling, s.raise
		s.raise = false
		s.mu.Unlock()
		if ceiling == 0 || s.cfg.MaxBitrateOnvif {
			ceiling = p.startingCeiling(s)
		}
		if raise && snapshot.Revision.AssignmentID == "" {
			ceiling = ceiling * 5 / 4
		}
		total += ceiling
		proposed[string(s.row.GetId())] = ceiling
		prof := api.SegmentProfile_builder{MaxBitrate: ceiling}
		if p.cfg.SegmentDuration > 0 {
			prof.DurationSeconds = int64(p.cfg.SegmentDuration.Seconds())
		}
		if s.cfg.KeyframeInterval > 0 {
			prof.KeyframeIntervalMs = s.cfg.KeyframeInterval.Milliseconds()
		}
		proposals = append(proposals, api.SourceProposal_builder{
			Source:      api.SourceRef_builder{Id: s.row.GetId()}.Build(),
			Profile:     prof.Build(),
			ContentType: s.cfg.contentType(),
			// A stream the producer reads it can show live; raw frames it
			// cannot (§39.3).
			LiveCapable: s.cfg.Kind != KindRaw,
		}.Build())
	}

	link := api.LinkProfile_builder{Mode: p.agreed().mode}
	if p.cfg.IdleTimeout > 0 {
		link.IdleTimeoutSeconds = int64(p.cfg.IdleTimeout.Seconds())
	}
	if p.cfg.AbandonTimeout > 0 {
		link.AbandonTimeoutSeconds = int64(p.cfg.AbandonTimeout.Seconds())
	}
	if p.cfg.AllocationHorizon > 0 {
		link.AllocationHorizonSeconds = int64(p.cfg.AllocationHorizon.Seconds())
	}

	request := api.SetNegotiateRequest_builder{Ref: api.SetRef_builder{Id: p.set.GetId()}.Build(), Link: link.Build(), Sources: proposals,
		Satellite: p.satellite.wanted()}
	managed := snapshot.Revision.AssignmentID != ""
	if managed {
		// Reserve peak simultaneous live traffic even with on-demand relay policy.
		// Preview may fail; neither capture nor an existing Source profile changed.
		if need := core.UplinkNeed(total, true); p.cfg.Uplink > 0 && need > p.cfg.Uplink {
			return refused(api.AdmissionWaitReason_ADMISSION_WAIT_REASON_UPLINK, need, p.cfg.Uplink,
				status.Error(codes.ResourceExhausted, "managed capture exceeds Producer uplink budget"))
		}
		id, _ := pdid.Parse(snapshot.Revision.AssignmentID)
		request.Catalog = api.CameraApplyTarget_builder{AssignmentId: id.Bytes(), AssignmentGeneration: snapshot.Revision.Generation, CatalogRevision: snapshot.Revision.Catalog}.Build()
		request.Preview = true
	}
	client := api.NewSetServiceClient(p.cp())
	resp, err := client.Negotiate(ctx, request.Build())
	if err != nil {
		return fmt.Errorf("negotiate: %w", err)
	}
	if managed {
		var reserve int64
		for _, ag := range resp.GetSources() {
			for _, s := range sources {
				if string(s.row.GetId()) == string(ag.GetSourceId()) && p.sourceByAlias(s.cfg.Alias) != s {
					reserve += ag.GetMaxLength()
				}
			}
		}
		if free := p.cfg.Buffer - p.heldBytes(); reserve > free {
			return refused(api.AdmissionWaitReason_ADMISSION_WAIT_REASON_BUFFER, reserve, max(free, 0),
				status.Error(codes.ResourceExhausted, "managed capture exceeds retained RAM admission budget"))
		}
	}
	if preview {
		return nil
	}
	if managed {
		request.Preview = false
		resp, err = client.Negotiate(ctx, request.Build())
		if err != nil {
			return fmt.Errorf("negotiate: %w", err)
		}
	}

	for _, a := range resp.GetAdjustments() {
		p.log.Info("adjusted", "source", mustId(a.GetSourceId()).String(), "field", a.GetField(), "proposed", a.GetProposed(), "agreed", a.GetAgreed(), "why", a.GetReason())
	}
	mode := resp.GetLink().GetMode()
	p.mu.Lock()
	p.terms = terms{version: resp.GetProfileVersion(), mode: mode, link: resp.GetLink()}
	p.mu.Unlock()
	p.relay.set(resp.GetRelay())
	p.satellite.Set(resp.GetSatellite())
	var agreed int64
	for _, ag := range resp.GetSources() {
		for _, s := range sources {
			if string(s.row.GetId()) != string(ag.GetSourceId()) {
				continue
			}
			prof := ag.GetProfile()
			agreed += prof.GetMaxBitrate()
			d := time.Duration(prof.GetDurationSeconds()) * time.Second
			sched := Schedule{
				Duration: d,
				Phase:    core.Phase(p.set.GetId(), int(s.row.GetOrdinal()), p.memberCount(), d),
				Ceiling:  prof.GetMaxBitrate() / 8 * prof.GetDurationSeconds(),
			}
			s.mu.Lock()
			s.profile = prof
			s.ceiling = prof.GetMaxBitrate()
			s.sched = sched
			if !managed && prof.GetMaxBitrate() != proposed[string(s.row.GetId())] {
				s.retune = true
			}
			s.mu.Unlock()
			p.log.Info("profile", "source", s.cfg.Alias, "max_bitrate", prof.GetMaxBitrate(), "duration", d.String(), "keyframe_ms", prof.GetKeyframeIntervalMs(), "phase", sched.Phase.String())
		}
	}
	// The uplink budget (§38.5), on the ceilings as agreed, which can be
	// more than proposed (auto_raise): 20% headroom, and once more when the
	// relay carries every camera at all times (§39.3).
	ra := resp.GetRelay()
	if need := core.UplinkNeed(agreed, ra != nil && ra.GetLive() != api.LivePolicy_LIVE_POLICY_ON_DEMAND); p.cfg.Uplink > 0 && need > p.cfg.Uplink {
		p.log.Warn("the ceilings exceed the uplink: 20% headroom, and once more for live at all times", "ceilings", agreed, "need", need, "uplink", p.cfg.Uplink)
	}

	return nil
}

// capture runs the source's capture process and cuts its stream; a pushed
// source's streams come from the listener instead (§38.9).
func (p *Producer) capture(ctx context.Context, s *source) error {
	if s.push != nil {
		return s.push.Run(ctx, func(st *pushStream) {
			st.OnIdle = func() {
				if c := s.currentCutter(); c != nil {
					c.Stop()
				}
			}
			if s.cfg.Kind == KindRaw {
				p.readFrames(ctx, s, st)
			} else {
				p.readMP4(ctx, s, st)
			}
		})
	}

	return s.capture.Run(ctx, func(r io.Reader) { p.readMP4(ctx, s, r) })
}

// newCapture is the capture process of a source that is not pushed, made
// with the producer so that it is there before anything that asks it.
func (p *Producer) newCapture(s *source) *Capture {
	return &Capture{
		Ffmpeg:                 p.cfg.Ffmpeg,
		AuthProvider:           p.cfg.AuthProvider,
		AuthProviderForAttempt: func() camera.AuthProvider { return p.sourceAuth(s) },
		Gst:                    p.cfg.Gst,
		Source:                 s.cfg,
		Log:                    p.log,
		RawLoops:               s.cfg.RawLoops,
		BeforeAttempt:          func(ctx context.Context) error { return p.beginSourceAttempt(ctx, s) },
		OnCredential:           func(ref *camera.CredentialRef) { p.sourceCredentialUsed(s, ref) },
		OnAttemptDone:          func(ctx context.Context) { p.endSourceAttempt(ctx, s) },
		OnLine: func(line string) bool {
			return (s.dark != nil && s.dark.observe(line)) || p.discontinuity(s, line)
		},
		Live: func(r io.Reader) { p.readLive(s, r) },
		OnDark: func() {
			if s.dark != nil {
				s.dark.darkSecond()
			}
		},
		Profile: func() (int64, time.Duration) {
			s.mu.Lock()
			defer s.mu.Unlock()
			kf := time.Duration(s.profile.GetKeyframeIntervalMs()) * time.Millisecond
			return s.ceiling, kf
		},
	}
}

// setCutter makes a new stream's cutter the source's.
func (s *source) setCutter(c *Cutter) {
	s.mu.Lock()
	s.cutter = c
	s.mu.Unlock()
}

// currentCutter is the cutter of the stream being read, nil before the
// first.
func (s *source) currentCutter() *Cutter {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.cutter
}

// liveFeedable says whether the live of a source's segment may be handed to
// the satellite its uploads go through, which feeds the relay from the
// upload (§41.8): the producer asks for a satellite, `live_feed` is `auto`,
// and the stream is fragmented MP4 with video that needs no live helper
// (§38.7), which a satellite does not run. Whether its uploads do go
// through the satellite, live, is the uploader's to say at each request.
func (p *Producer) liveFeedable(s *source) bool {
	if !p.satellite.wanted() || p.cfg.Upload.LiveFeed == LiveFeedProducer {
		return false
	}
	s.mu.Lock()
	prefix := s.prefix
	s.mu.Unlock()
	if len(prefix) == 0 {
		return false
	}
	init, err := fmp4.ParseInit(prefix)

	return err == nil && init.Video() != nil && !needsOpus(init)
}

// newCutter is the source's cutter for one stream, handing segments to
// the uploads as the mode says.
func (p *Producer) newCutter(s *source) *Cutter {
	epoch := s.currentEpoch()
	return &Cutter{
		Now: p.now,
		Schedule: func() Schedule {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.sched
		},
		Open: func(seg *Segment) {
			seg.CaptureEpoch = epoch
			seg.Live = p.liveFeedable(s)
			if s.dark != nil && s.dark.Suppressed() {
				// Opened in the dark: skipped unless the scene is lit
				// before it closes (§38.10).
				seg.SetDark(true)
			}
			if p.agreed().mode == api.UploadMode_UPLOAD_MODE_LIVE {
				p.enqueue(s, seg)
			}
		},
		Out: func(seg *Segment) {
			if p.agreed().mode != api.UploadMode_UPLOAD_MODE_LIVE {
				p.enqueue(s, seg)
			} else {
				// Already queued at open; a dark one waits for its close.
				select {
				case s.wake <- struct{}{}:
				default:
				}
			}
			if seg.Early {
				p.m.earlyCuts.Add(context.Background(), 1, sourceAttr(s.cfg.Alias))
				s.mu.Lock()
				s.raise = true
				s.mu.Unlock()
			}
		},
		Prefix: func() []byte {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.prefix
		},
		OnPrefix: func(b []byte) {
			s.mu.Lock()
			s.prefix = b
			s.mu.Unlock()
		},
		// A ceiling the CP agreed other than proposed is the encoder's from
		// the next segment on (§38.5); an encoder that has started with it
		// since is left alone.
		Boundary: func() bool {
			s.mu.Lock()
			retune := s.retune
			s.retune = false
			s.mu.Unlock()

			return retune && s.capture != nil && s.capture.Outdated()
		},
	}
}

// readMP4 cuts one fragmented MP4 stream, a capture's stdout or a pushed
// stream, until it ends (§38.2).
func (p *Producer) readMP4(ctx context.Context, s *source, r io.Reader) {
	s.mu.Lock()
	ticket := s.ticket
	s.mu.Unlock()
	progress := captureProgress{ticket: ticket}
	reader := NewMP4Reader(r)
	cutter := p.newCutter(s)
	s.setCutter(cutter)
	// A capture is watched for stalls; a pushed stream may pause on purpose
	// and has its idle window instead (§38.9).
	var stall *stallTracker
	if s.push == nil {
		stall = &stallTracker{}
		watch, unwatch := context.WithCancel(ctx)
		defer unwatch()
		go p.watchStall(watch, s, stall)
	}
	var f Frame
	started := time.Now()
	checked, restarting := false, false
	for {
		if err := reader.Next(&f); err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				p.log.Warn("stream", "source", s.cfg.Alias, "err", err.Error())
			}
			break
		}
		cutter.Feed(&f)
		if cutter.Ended() {
			// The segment closed at its boundary for the encoder to take
			// the agreed profile (§38.5): what the old process writes
			// until it ends is not kept, and the next one's stream opens
			// the next segment.
			if !restarting {
				restarting = true
				p.log.Info("capture restarted at the segment boundary for the agreed profile", "source", s.cfg.Alias)
				s.capture.Restart()
			}
			continue
		}
		if s.capture == nil || !s.capture.Split() {
			// The one stream there is: what is recorded is what live gets.
			p.relay.feedEpoch(s, &f, reader.Init(), ticket.Epoch)
		}
		p.observeApplication(s, &progress, &f, reader.Init())
		s.accountFrame(&f, 0)
		p.accountGap(s, &f)
		if stall == nil {
			// Pushed.
		} else if f.Kind == FramePrefix {
			stall.reset()
		} else if v := reader.Init().Video(); f.Frames > 0 && v != nil && v.Timescale > 0 {
			media := time.Duration(f.Ticks) * time.Second / time.Duration(v.Timescale)
			quiet, hidden, warned := stall.seen(p.now(), media)
			p.accountStall(s, quiet, hidden, warned)
		}
		if !checked && time.Since(started) > 10*time.Second {
			checked = true
			p.startupCheck(s, cutter.Stats())
		}
	}
	// The camera stopped: the segment closes where the recording did (§15).
	cutter.Stop()
}

// readLive feeds the relay from a capture's live output (split.go) until it
// ends. It touches nothing of the recording, and the tee it feeds drops
// rather than waits.
func (p *Producer) readLive(s *source, r io.Reader) {
	s.mu.Lock()
	epoch := s.ticket.Epoch
	s.mu.Unlock()
	reader := NewMP4Reader(r)
	var f Frame
	for {
		if err := reader.Next(&f); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, os.ErrClosed) && !errors.Is(err, os.ErrDeadlineExceeded) {
				p.log.Warn("live output; live goes on from the recording's fragments", "source", s.cfg.Alias, "err", err.Error())
			}
			break
		}
		p.relay.feedEpoch(s, &f, reader.Init(), epoch)
	}
	p.relay.rejoin(s)
}

// readFrames cuts one raw stream (§38.9) until it ends: frames, cut at
// frame boundaries, the last prefix frame in front of every lamina.
func (p *Producer) readFrames(ctx context.Context, s *source, r io.Reader) {
	reader := NewFrameReader(r)
	cutter := p.newCutter(s)
	s.setCutter(cutter)
	var f Frame
	for {
		if err := reader.Next(&f); err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				p.log.Warn("stream", "source", s.cfg.Alias, "err", err.Error())
			}
			break
		}
		cutter.Feed(&f)
		s.accountFrame(&f, FrameHeader)
	}
	cutter.Stop()
}

// accountGap counts a fragment whose longest frame stands for frames that
// never arrived (§38.6): the camera's, dropped because nothing took them in
// time. A source with no frame rate configured is taken at 30.
func (p *Producer) accountGap(s *source, f *Frame) {
	if f.Longest <= 0 {
		return
	}
	fps := s.cfg.Fps
	if fps <= 0 {
		fps = 30
	}
	frame := time.Second / time.Duration(fps)
	// Past one and three quarters of a frame: a camera's own jitter stays
	// under one and a half, and one frame missing makes two.
	if f.Longest*4 <= frame*7 {
		return
	}
	attr := sourceAttr(s.cfg.Alias)
	p.m.frameGaps.Add(context.Background(), 1, attr)
	p.m.framesMissed.Add(context.Background(), int64((f.Longest+frame/2)/frame)-1, attr)
}

// startupCheck is the ten-second look at what a capture produces (§38.3):
// st is what its cutter counted by then.
func (p *Producer) startupCheck(s *source, st CutStats) {
	if st.KeyInterval > 2500*time.Millisecond {
		p.log.Warn("keyframe interval above 2 s; expect early cuts", "source", s.cfg.Alias, "interval", st.KeyInterval.String())
	}
	s.mu.Lock()
	rate := s.rate(10)
	ceiling := s.ceiling
	s.mu.Unlock()
	if ceiling > 0 && rate > int64(float64(ceiling)*0.95) {
		p.log.Warn("measured rate at the ceiling; expect early cuts or poor motion quality", "source", s.cfg.Alias, "rate", rate, "ceiling", ceiling)
	}
}

// account keeps the per-second counters (§38.5): bytes and frames per
// second, and whether the trailing keyframe interval sat at the cap.
// accountFrame counts a frame into the second: its bytes, with `header`
// more for a raw frame's own header, and its video frames.
func (s *source) accountFrame(f *Frame, header int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.lastTick.IsZero() {
		s.lastTick = now.Truncate(time.Second)
	}
	for now.Sub(s.lastTick) >= time.Second {
		// Close the second: was its trailing keyframe interval at the cap?
		s.closeSecond()
		s.lastTick = s.lastTick.Add(time.Second)
		s.secIdx = (s.secIdx + 1) % 60
		s.secBytes[s.secIdx] = 0
		s.secFrames[s.secIdx] = 0
	}
	s.secBytes[s.secIdx] += int64(header + len(f.Payload))
	if f.Kind == FrameData {
		s.secFrames[s.secIdx] += int64(f.Frames)
	}
}

func (s *source) closeSecond() {
	s.seconds++
	window := 2
	if s.cutter != nil {
		if kf := s.cutter.Stats().KeyInterval; kf > 0 {
			window = int((kf + time.Second - 1) / time.Second)
			if window < 1 {
				window = 1
			}
			if window > 10 {
				window = 10
			}
		}
	}
	var sum int64
	for i := 0; i < window; i++ {
		sum += s.secBytes[(s.secIdx-i+60)%60]
	}
	allowed := float64(s.ceiling) / 8 * float64(window)
	at := s.ceiling > 0 && float64(sum) >= 0.95*allowed
	if at {
		s.atCap++
		s.run++
	} else {
		if s.run >= 3 && s.run <= 60 {
			s.episodes++
		}
		s.run = 0
	}
}

// rate is the measured rate over the last n seconds, in bits per second.
func (s *source) rate(n int) int64 {
	if n > 60 {
		n = 60
	}
	var sum int64
	for i := 1; i <= n; i++ {
		sum += s.secBytes[(s.secIdx-i+60)%60]
	}
	if n == 0 {
		return 0
	}

	return sum * 8 / int64(n)
}

func (s *source) frameRate() float64 {
	var sum int64
	for i := 1; i <= 10; i++ {
		sum += s.secFrames[(s.secIdx-i+60)%60]
	}

	return float64(sum) / 10
}

// enqueue hands a segment to the source's uploader, giving up the oldest
// unstored one when the RAM budget is exceeded (§16).
func (p *Producer) enqueue(s *source, seg *Segment) {
	s.mu.Lock()
	s.pending = append(s.pending, seg)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
	p.enforceBudget()
}

// enforceBudget gives up the oldest unstored segments while what is held
// exceeds the RAM budget (§16), whatever their uploads are doing: one to a
// slow or silent node lasts resume_timeout for every candidate, and the
// capture does not wait for it. Their bytes go at once; each source's
// uploader counts and reports its own (uploads).
//
// Only a source that is behind gives any up: one with a closed segment
// waiting behind another. A source that keeps up holds the segment it is
// finishing and the one it records, which is what the budget must cover
// anyway, and a brief excess does not cost it an upload about to be done.
func (p *Producer) enforceBudget() {
	p.budgetMu.Lock()
	defer p.budgetMu.Unlock()
	for p.overBudget() {
		var from *source
		var oldest *Segment
		var began time.Time
		for _, s := range p.retainedSources() {
			seg := s.behind()
			if seg == nil {
				continue
			}
			if at, _ := seg.Span(); oldest == nil || at.Before(began) {
				from, oldest, began = s, seg, at
			}
		}
		if oldest == nil {
			return
		}
		from.giveUp(oldest)
	}
}

// behind is the source's oldest closed segment that holds bytes, when
// another one waits behind it; nil when the source keeps up.
func (s *source) behind() *Segment {
	s.mu.Lock()
	defer s.mu.Unlock()
	var first *Segment
	for _, seg := range s.pending {
		if _, gone := seg.GivenUp(); gone || !seg.Closed() || seg.Held() == 0 {
			continue
		}
		if first != nil {
			return first
		}
		first = seg
	}

	return nil
}

// giveUp gives up a segment of the source for the RAM budget: the upload
// of it ends, and its bytes go.
func (s *source) giveUp(seg *Segment) {
	s.mu.Lock()
	seg.GiveUp()
	if len(s.pending) > 0 && s.pending[0] == seg && s.abort != nil {
		s.abort()
	}
	s.mu.Unlock()
	seg.Discard()
}

// uploads is one source's upload worker: segments in order, one at a time.
// A segment that could not be stored is kept and tried again after a
// backoff, for as long as the RAM budget allows (§16): the oldest unstored
// segment is the one dropped when the budget is exceeded, in the middle of
// its upload too (enforceBudget). Only an allocation the CP refuses for
// good ends a segment at once.
func (p *Producer) uploads(ctx context.Context, s *source) error {
	p.uploader.init()
	var backoff time.Duration
	refused := refusals{patience: p.uploader.Cfg.ResumeTimeout}
	release := func() {}
	defer func() { release() }()
	for {
		s.mu.Lock()
		var seg *Segment
		if len(s.pending) > 0 {
			seg = s.pending[0]
		}
		al := s.headAlloc
		s.mu.Unlock()
		if seg == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-s.wake:
			}
			continue
		}

		// What is done for this segment ends when the budget gives it up.
		release()
		hctx, cancel := context.WithCancel(ctx)
		release = cancel
		s.mu.Lock()
		s.abort = cancel
		s.mu.Unlock()

		if seg.Dark() {
			// A dark segment is held until it closes, in case the scene is
			// lit meanwhile, then skipped (§38.10).
			if !seg.Closed() {
				select {
				case <-ctx.Done():
					return nil
				case <-s.wake:
				}
				continue
			}
			if al == nil {
				var err error
				al, err = p.allocationFor(hctx, s, seg)
				if err != nil {
					if refused.final(err) {
						p.skip(ctx, s, seg, nil)
						backoff = 0
						continue
					}
					backoff = nextBackoff(backoff)
					p.log.Warn("no allocation for a skipped segment; keeping it", "source", s.cfg.Alias, "started", seg.Started, "err", err.Error(), "retry_in", backoff.String())
					if !sleep(hctx, backoff) && ctx.Err() != nil {
						return nil
					}
					continue
				}
				refused.none()
				s.mu.Lock()
				s.headAlloc = al
				s.mu.Unlock()
			}
			p.skip(ctx, s, seg, al)
			backoff = 0
			continue
		}

		p.enforceBudget()
		if at, ok := seg.GivenUp(); ok {
			// The budget gave it up, waiting or in the middle of its
			// upload (§16). What was let go of it before is where it was
			// let go to, and makes a lamina there (§12.2, §41.9).
			if at > 0 {
				p.cutShort(ctx, s, seg, al, at, errors.New("over the RAM budget"))
			} else {
				p.drop(ctx, s, seg, "over the RAM budget")
			}
			backoff = 0
			continue
		}
		if p.overBudget() {
			// No source is behind, and what they hold is more than the
			// budget all the same: the segment about to go is dropped (§16).
			p.drop(ctx, s, seg, "over the RAM budget")
			backoff = 0
			continue
		}

		if al == nil || !al.GetDateExpired().AsTime().After(p.now().Add(time.Minute)) {
			var err error
			al, err = p.allocationFor(hctx, s, seg)
			if err != nil {
				if refused.final(err) {
					p.drop(ctx, s, seg, "no allocation: "+err.Error())
					backoff = 0
					continue
				}
				backoff = nextBackoff(backoff)
				p.log.Warn("no allocation; keeping the segment", "source", s.cfg.Alias, "started", seg.Started, "err", err.Error(), "retry_in", backoff.String())
				if !sleep(hctx, backoff) && ctx.Err() != nil {
					return nil
				}
				continue
			}
			refused.none()
			s.mu.Lock()
			s.headAlloc = al
			s.mu.Unlock()
		}

		res := p.uploader.Upload(hctx, al, seg)
		if ctx.Err() != nil {
			return nil
		}
		if res.Cut {
			p.cutShort(ctx, s, seg, al, seg.Released(), res.Err)
			backoff = 0
			continue
		}
		if res.HandedOff {
			// The satellite holds the whole segment and delivers it (§41.9):
			// the producer let its bytes go, and the lamina is the
			// satellite's to store, or to report.
			s.mu.Lock()
			s.finish(seg)
			s.handedOff++
			s.handedOffBytes += seg.Len()
			s.mu.Unlock()
			backoff = 0
			if p.satellite != nil {
				p.satellite.handedOff.Add(1)
				p.satellite.handedOffBytes.Add(seg.Len())
			}
			p.log.Info("handed off", "source", s.cfg.Alias, "key", al.GetLaminaKey(), "bytes", seg.Len())
			p.m.segments.Add(ctx, 1, metric.WithAttributes(attribute.String("source", s.cfg.Alias), attribute.String("outcome", "handed_off")))
			p.m.handedOffBytes.Add(ctx, seg.Len(), sourceAttr(s.cfg.Alias))
			continue
		}
		if !res.Stored {
			if _, ok := seg.GivenUp(); ok {
				continue
			}
			if res.Foreign {
				s.mu.Lock()
				s.notOurs(al)
				s.mu.Unlock()
				backoff = nextBackoff(backoff)
				p.log.Info("the slot's lamina holds what was recorded before a restart; the segment gets its own", "source", s.cfg.Alias, "key", al.GetLaminaKey(), "retry_in", backoff.String())
				if !sleep(hctx, backoff) && ctx.Err() != nil {
					return nil
				}
				continue
			}
			if m := al.GetMaxLength(); res.TooLong && m > 0 && seg.Len() > m {
				// No node takes it whole, and trying on would hold the
				// queue. What a node kept of a live one is an incomplete
				// lamina (§12.5).
				p.drop(ctx, s, seg, "longer than max_length")
				backoff = 0
				continue
			}
			// Every candidate failed: the next try asks the CP again, which
			// answers the same lamina with fresh attempts wherever writes
			// are taken by then.
			s.mu.Lock()
			s.headAlloc = nil
			s.mu.Unlock()
			backoff = nextBackoff(backoff)
			p.log.Warn("not stored yet; keeping the segment", "source", s.cfg.Alias, "key", al.GetLaminaKey(), "err", res.Err, "retry_in", backoff.String())
			if !sleep(hctx, backoff) && ctx.Err() != nil {
				return nil
			}
			continue
		}
		backoff = 0
		s.mu.Lock()
		s.finish(seg)
		s.stored++
		s.mu.Unlock()
		p.log.Info("stored", "source", s.cfg.Alias, "key", al.GetLaminaKey(), "bytes", seg.Len(), "attempts", res.Attempts)
		p.m.segments.Add(ctx, 1, metric.WithAttributes(attribute.String("source", s.cfg.Alias), attribute.String("outcome", "stored")))
	}
}

// cutShort ends a segment where its node, or the satellite, has it (§12.2,
// §41.9): off the queue and counted, but not reported lost, since the node
// makes an incomplete lamina of what it holds (§15). What the capture still
// writes into it goes nowhere.
func (p *Producer) cutShort(ctx context.Context, s *source, seg *Segment, al *api.Allocation, at int64, why error) {
	seg.Discard()
	s.mu.Lock()
	s.finish(seg)
	s.cut++
	s.mu.Unlock()
	p.log.Warn("cut short", "source", s.cfg.Alias, "key", al.GetLaminaKey(), "offset", at, "err", why)
	p.m.segments.Add(ctx, 1, metric.WithAttributes(attribute.String("source", s.cfg.Alias), attribute.String("outcome", "cut")))
}

// drop gives a segment up: it leaves the queue, its lamina, if it has one,
// is reported LOST (§13), and the count says so. The lamina is the one the
// head was handed (headObj): an upload that failed lets its allocation go
// for fresh attempts, so headAlloc is nil by the time the RAM budget drops
// the segment, and the lamina is the segment's all the same.
func (p *Producer) drop(ctx context.Context, s *source, seg *Segment, why string) {
	lostBytes := seg.Len()
	seg.Discard()
	s.mu.Lock()
	al, obj := s.headAlloc, s.headObj
	key := ""
	if al != nil {
		key, obj = al.GetLaminaKey(), al.GetLaminaId()
	}
	// Logged as it is counted, and both before the CP is told, which can
	// take seconds: what this host says of the loss does not wait on the
	// network, and whoever sees the count sees the line.
	p.log.Warn("lost", "source", s.cfg.Alias, "started", seg.Started, "key", key, "why", why)
	s.finish(seg)
	s.lost++
	s.lostBytes += lostBytes
	s.mu.Unlock()
	p.m.segments.Add(ctx, 1, metric.WithAttributes(attribute.String("source", s.cfg.Alias), attribute.String("outcome", "lost")))
	if obj != nil {
		p.uploader.GiveUp(ctx, obj, key, why)
	}
}

// skip lets a dark segment go (§38.10): the CP is told its lamina holds
// nothing on purpose, when it has one, and the count says so.
func (p *Producer) skip(ctx context.Context, s *source, seg *Segment, al *api.Allocation) {
	seg.Discard()
	s.mu.Lock()
	s.finish(seg)
	s.skipped++
	s.mu.Unlock()
	key := ""
	if al != nil {
		key = al.GetLaminaKey()
		if err := p.uploader.Skip(ctx, al, seg.Ended, api.LaminaSkipReason_LAMINA_SKIP_REASON_DARK); err != nil {
			p.log.Warn("skip not recorded", "source", s.cfg.Alias, "key", key, "err", err.Error())
		}
	}
	p.log.Info("skipped", "source", s.cfg.Alias, "started", seg.Started, "key", key, "why", "dark")
	p.m.segments.Add(ctx, 1, metric.WithAttributes(attribute.String("source", s.cfg.Alias), attribute.String("outcome", "skipped")))
}

// finish takes the head segment off the queue and remembers its lamina as
// the one the next segment names as `after` (§15). What was handed in the
// slots before this segment's is let go: the segments to come are in its
// slot or later. The lock is held.
func (s *source) finish(seg *Segment) {
	if len(s.pending) > 0 && s.pending[0] == seg {
		s.pending = s.pending[1:]
	}
	if s.headObj != nil {
		s.lastObj = s.headObj
	}
	s.headObj, s.headAlloc = nil, nil
	s.head++
	slot := s.sched.SlotOf(seg.Started).Unix()
	for id, h := range s.taken {
		if h.slot < slot {
			delete(s.taken, id)
		}
	}
}

// handed is which head a lamina was handed to, and its slot.
type handed struct {
	head int64
	slot int64
}

// first says whether no segment of the slot but the head was handed a
// lamina: the head is the slot's first. The lock is held.
func (s *source) first(slot int64) bool {
	for _, h := range s.taken {
		if h.slot == slot && h.head != s.head {
			return false
		}
	}

	return true
}

// another says whether an allocation names a lamina a segment before the
// head was handed. The lock is held.
func (s *source) another(al *api.Allocation) bool {
	h, ok := s.taken[string(al.GetLaminaId())]

	return ok && h.head != s.head
}

// notOurs gives back the head's lamina, which holds what this producer
// recorded in the slot before it restarted: the head is allocated one of its
// own, after it (§15). The lock is held.
func (s *source) notOurs(al *api.Allocation) {
	id := string(al.GetLaminaId())
	h := s.taken[id]
	h.head = s.head - 1
	s.taken[id] = h
	s.lastObj, s.headObj, s.headAlloc = al.GetLaminaId(), nil, nil
}

// hand gives the head an allocation's lamina. The lock is held.
func (s *source) hand(al *api.Allocation, slot int64) {
	s.taken[string(al.GetLaminaId())] = handed{head: s.head, slot: slot}
	s.headObj = al.GetLaminaId()
}

// permanent says an allocation error will not go away by asking again: the
// CP refused the segment itself (a start further ahead than the horizon
// allows, §10) or the slot holds it already.
func permanent(err error) bool {
	return errors.Is(err, errSlotStored) || status.Code(err) == codes.InvalidArgument
}

// refusals tells a refusal that passes from one that stays. FAILED_
// PRECONDITION, PERMISSION_DENIED and NOT_FOUND are about how the source or
// the producer stands with the CP just now, not about the segment: a
// ceiling not negotiated yet, a managed source waiting for its starting
// ticket, a row that moved under the write, the certificate changed a
// moment before the connection. A segment whole in RAM is not dropped for
// that. They are final once they have lasted for patience with no
// allocation between.
type refusals struct {
	patience time.Duration
	since    time.Time
}

// final says whether an allocation error ends the segment.
func (r *refusals) final(err error) bool {
	if permanent(err) {
		return true
	}
	if token.IsNoSigningKey(err) {
		// The control plane's to mend, however long that takes.
		r.none()
		return false
	}
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.PermissionDenied, codes.NotFound:
	default:
		// The CP did not say: out of reach, or busy.
		r.none()
		return false
	}
	if r.since.IsZero() {
		r.since = time.Now()
	}

	return time.Since(r.since) > r.patience
}

// none is an answer that is no refusal.
func (r *refusals) none() { r.since = time.Time{} }

// nextBackoff doubles from a second to half a minute.
func nextBackoff(d time.Duration) time.Duration {
	if d == 0 {
		return time.Second
	}
	if d >= 30*time.Second {
		return 30 * time.Second
	}

	return min(2*d, 30*time.Second)
}

// sleep waits, or answers false when the context ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

var errSlotStored = errors.New("the slot was already stored")

// errTaken is an answer naming a lamina an earlier segment was handed. The
// CP takes a request for a retry of the slot's last lamina by their
// starts, unless `after` names that one (§12.1, §15), and the starts of a
// burst's segments can tie within a millisecond. Asked again once that
// lamina's commit has reached it, the CP answers a lamina of the
// segment's own.
var errTaken = errors.New("the answer names a lamina an earlier segment has")

// overBudget says whether retained segments exceed the RAM budget: what
// is held, which under `retain: written` is less than their length (§16).
func (p *Producer) overBudget() bool { return p.heldBytes() > p.cfg.Buffer }
func (p *Producer) heldBytes() int64 {
	var total int64
	for _, s := range p.retainedSources() {
		s.mu.Lock()
		for _, seg := range s.pending {
			total += seg.Held()
		}
		s.mu.Unlock()
	}

	return total
}

// allocationFor is the allocation of the slot the head segment belongs
// to, from what was fetched ahead or on demand (§12.1), for a lamina no
// other segment was handed (§15).
func (p *Producer) allocationFor(ctx context.Context, s *source, seg *Segment) (*api.Allocation, error) {
	s.mu.Lock()
	slot := s.sched.SlotOf(seg.Started).Unix()
	al := s.allocs[slot]
	delete(s.allocs, slot)
	// The prefetch asks for the slot, and the CP answers the slot's lamina
	// for as long as that is PENDING: it is the slot's first segment's.
	// The segments after it ask for theirs, each naming the one before.
	if al != nil && al.GetCaptureEpoch() == seg.CaptureEpoch && s.first(slot) && !s.another(al) && al.GetDateExpired().AsTime().After(p.now().Add(time.Minute)) && len(al.GetCandidates()) > 0 {
		s.hand(al, slot)
		s.mu.Unlock()

		return al, nil
	}
	last, mine := s.lastObj, s.headObj
	s.mu.Unlock()

	actx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req := api.LaminaAllocateRequest_builder{
		CaptureEpoch: seg.CaptureEpoch,
		Source:       api.SourceRef_builder{Id: s.row.GetId()}.Build(),
		DateStarted:  timestamppb.New(seg.Started),
		UptimeMs:     p.uptimeMs(),
	}
	if len(last) > 0 {
		req.After = api.LaminaRef_builder{Id: last}.Build()
	}
	if len(mine) > 0 {
		// Asked again: the same segment, which has a lamina (§12.1).
		req.Lamina = api.LaminaRef_builder{Id: mine}.Build()
	}
	al, err := api.NewLaminaServiceClient(p.cp()).Allocate(actx, req.Build())
	if err != nil {
		return nil, err
	}
	if len(al.GetCandidates()) == 0 {
		return nil, errSlotStored
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.another(al) {
		return nil, errTaken
	}
	s.hand(al, slot)

	return al, nil
}

// uptimeMs is how long this producer has run, and never zero, which would
// not say.
func (p *Producer) uptimeMs() int64 {
	if p.began.IsZero() {
		return 0
	}

	return max(1, time.Since(p.began).Milliseconds())
}

// allocations fetches allocations ahead for every member (§12.1).
func (p *Producer) allocations(ctx context.Context) error {
	for {
		if len(p.activeSources()) == 0 {
			if !sleep(ctx, time.Second) {
				return nil
			}
			continue
		}
		horizon := time.Duration(p.agreed().link.GetAllocationHorizonSeconds()) * time.Second
		if horizon <= 0 {
			horizon = 10 * time.Minute
		}
		actx, cancel := context.WithTimeout(ctx, 30*time.Second)
		resp, err := api.NewSetServiceClient(p.cp()).Allocate(actx, api.SetAllocateRequest_builder{
			Ref:      api.SetRef_builder{Id: p.set.GetId()}.Build(),
			UptimeMs: p.uptimeMs(),
		}.Build())
		cancel()
		if err != nil {
			p.log.Warn("allocate", "err", err.Error())
		} else {
			if err := p.negotiateNewer(ctx, resp.GetProfileVersion()); err != nil {
				p.log.Warn("negotiate", "err", err.Error())
			}
			for _, al := range resp.GetAllocations() {
				for _, s := range p.activeSources() {
					if string(s.row.GetId()) != string(al.GetSourceId()) {
						continue
					}
					s.mu.Lock()
					s.allocs[s.sched.SlotOf(al.GetDateStarted().AsTime()).Unix()] = al
					// Forget what has expired.
					for k, v := range s.allocs {
						if v.GetDateExpired().AsTime().Before(time.Now()) {
							delete(s.allocs, k)
						}
					}
					s.mu.Unlock()
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(horizon / 3):
		}
	}
}

// ticks closes seconds for idle sources and renegotiates after early cuts.
func (p *Producer) ticks(ctx context.Context) error {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		// A segment being recorded grows between two of enqueue's looks.
		p.enforceBudget()
		raise := false
		now := p.now()
		for _, s := range p.activeSources() {
			if s.dark != nil {
				s.dark.tick(now)
			}
			s.mu.Lock()
			if s.raise {
				raise = true
			}
			s.mu.Unlock()
		}
		if raise {
			// A ceiling exceeded was a declaration that was wrong: +25% at the
			// next negotiation (§38.5), applied by the encoder at its next
			// start.
			if err := p.negotiate(ctx); err != nil {
				p.log.Warn("negotiate after early cut", "err", err.Error())
			}
		}
	}
}

// heartbeats reports every source and the host (§38.6).
func (p *Producer) heartbeats(ctx context.Context) error {
	t := time.NewTicker(p.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		if p.agent.MustJoin() {
			err := p.readmit(ctx)
			if err == nil {
				err = p.resume(ctx)
			}
			switch {
			case ctx.Err() != nil:
				return nil
			case errors.Is(err, ErrReplaced):
				return err
			case err != nil:
				p.log.Warn("join", "err", err.Error())
			}
		}
		err := p.heartbeat(ctx)
		p.agent.Answered(err)
		if err != nil {
			p.log.Warn("heartbeat", "err", err.Error())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		case <-p.heartbeatWake:
		}
	}
}

func (p *Producer) heartbeat(ctx context.Context) error {
	var reports []*api.SourceReport
	for _, s := range p.activeSources() {
		s.mu.Lock()
		var st CutStats
		if s.cutter != nil {
			st = s.cutter.Stats()
		}
		var in input
		if s.push != nil {
			in = s.push
		} else if s.capture != nil {
			in = s.capture
		}
		if s.catalogRevision.AssignmentID != "" && s.ticket.Epoch == "" {
			s.mu.Unlock()
			continue
		}
		r := api.SourceReport_builder{
			CaptureEpoch:       s.ticket.Epoch,
			SourceId:           s.row.GetId(),
			InputUp:            in != nil && in.Up() && time.Since(st.LastKey) < 10*time.Second,
			FrameRate:          s.frameRate(),
			MeasuredBitrate:    s.rate(60),
			MaxBitrate:         s.ceiling,
			KeyframeIntervalMs: st.KeyInterval.Milliseconds(),
			EarlyCuts:          st.EarlyCuts,
			SecondsAtCap:       s.atCap,
			Episodes:           s.episodes,
			SecondsTotal:       s.seconds,
			Dark:               s.dark != nil && s.dark.Suppressed(),
		}
		if s.catalogRevision.AssignmentID != "" {
			r.InputUp = r.InputUp && !s.attemptEnded && s.proof != nil && s.proof.Epoch == s.ticket.Epoch
		}
		if in != nil {
			r.CaptureRestarts = in.Restarts()
			if !in.Up() {
				r.Error = in.LastError()
			}
		}
		if s.capture != nil {
			r.RateControl = s.capture.RateControl()
		}
		s.atCap, s.episodes, s.seconds = 0, 0, 0
		s.mu.Unlock()
		reports = append(reports, r.Build())
		up := int64(0)
		if r.InputUp {
			up = 1
		}
		p.m.input.Record(ctx, up, sourceAttr(s.cfg.Alias))
		p.m.rate.Record(ctx, r.MeasuredBitrate, sourceAttr(s.cfg.Alias))
		p.m.fps.Record(ctx, r.FrameRate, sourceAttr(s.cfg.Alias))
		p.m.keyframe.Record(ctx, r.KeyframeIntervalMs, sourceAttr(s.cfg.Alias))
		p.m.restarts.Record(ctx, r.CaptureRestarts, sourceAttr(s.cfg.Alias))
		dark := int64(0)
		if r.Dark {
			dark = 1
		}
		p.m.dark.Record(ctx, dark, sourceAttr(s.cfg.Alias))
	}
	p.relay.mu.Lock()
	p.m.dropped.Record(ctx, p.relay.dropped)
	p.relay.mu.Unlock()
	p.m.transcodes.Record(ctx, p.relay.transcodes())
	p.m.cpu.Record(ctx, cpuLoad())
	p.m.temperature.Record(ctx, socTemperature())
	var uplink int64
	have := map[string]bool{}
	for _, s := range p.activeSources() {
		s.mu.Lock()
		uplink += s.rate(60)
		s.mu.Unlock()
		if s.row != nil {
			have[string(s.row.GetId())] = true
		}
	}
	p.m.uplink.Record(ctx, uplink)
	// A source the producer no longer has hands the satellite nothing.
	p.satellite.keepLive(have)

	hctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ifs, told := p.agent.Moved()
	resp, err := api.NewProducerServiceClient(p.cp()).Heartbeat(hctx, api.ProducerHeartbeatRequest_builder{
		Interfaces: ifs,
		Sources:    reports,
		Load:       api.HostLoad_builder{Cpu: cpuLoad(), Temperature: socTemperature()}.Build(),
		CaHash:     p.agent.BundleHash(),
		Version:    hostagent.Version,
		Admission:  p.admission.Load(),
		Uplink:     p.cfg.Uplink,
		Upload:     p.satellite.report(),
	}.Build())
	if err != nil {
		return err
	}
	told()
	p.relay.set(resp.GetRelay())
	p.satellite.Set(resp.GetSatellite())
	if err := p.negotiateNewer(ctx, resp.GetProfileVersion()); err != nil {
		p.log.Warn("negotiate", "err", err.Error())
	}
	for _, sg := range resp.GetSuggestions() {
		p.log.Info("suggestion", "source", mustId(sg.GetSourceId()).String(), "max_bitrate", sg.GetMaxBitrate(), "suggested", sg.GetSuggested(), "applied", sg.GetApplied(), "why", sg.GetReason())
	}
	if resp.GetRenewCertificate() || p.agent.NeedsRenewal(time.Now()) {
		p.renewing.Store(true)
		defer p.renewing.Store(false)
		if err := p.agent.Renew(ctx, p.conn.Load(), func(ctx context.Context, conn *grpc.ClientConn, csr []byte) ([]byte, []byte, error) {
			r, err := api.NewProducerServiceClient(conn).RenewCertificate(ctx, api.ProducerRenewCertificateRequest_builder{Csr: csr}.Build())
			if err != nil {
				return nil, nil, err
			}

			return r.GetCertificate(), r.GetCaBundle(), nil
		}); err != nil {
			p.log.Warn("renew certificate", "err", err.Error())
		} else {
			p.log.Info("certificate renewed; reconnecting")
			if err := p.reconnect(ctx); err != nil {
				p.log.Warn("reconnect", "err", err.Error())
			}
		}
	}

	return nil
}

func cpuLoad() float64 { return hostagent.Load() }

func socTemperature() float64 { return hostagent.Temperature() }

// ParseBitrate reads "4Mbps", "64kbps", "4000000".
func ParseBitrate(v string) (int64, error) {
	v = strings.TrimSpace(strings.ToLower(v))
	if v == "" || v == "auto" {
		return 0, nil
	}
	v = strings.TrimSuffix(v, "bps")
	v = strings.TrimSuffix(v, "b/s")
	mult := 1.0
	switch {
	case strings.HasSuffix(v, "k"):
		mult, v = 1e3, strings.TrimSuffix(v, "k")
	case strings.HasSuffix(v, "m"):
		mult, v = 1e6, strings.TrimSuffix(v, "m")
	case strings.HasSuffix(v, "g"):
		mult, v = 1e9, strings.TrimSuffix(v, "g")
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return 0, fmt.Errorf("bitrate %q: %w", v, err)
	}

	return int64(f * mult), nil
}

var _ = z.Ptr[int]
var _ = status.Code
var _ = codes.OK
