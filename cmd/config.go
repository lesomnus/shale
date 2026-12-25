// Package cmd is this app's own wiring, and it is short on purpose.
//
// Everything that does not change from one app to the next is in payday. What
// is left is here, and it is deliberately **not** hidden behind a
// `payday.Serve(cfg)`: the stack, the order of the interceptors and which
// server the wall is on are the decisions a reader of an app most needs to be
// able to see, and a framework that hid them would be hiding the only part
// worth reading.
package cmd

import (
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/sso"
	"path/filepath"
	"time"

	"github.com/lesomnus/payday/config"
	"github.com/lesomnus/shale/camera"
)

// Name is what this app is called, and it is the only place it is written.
// The environment prefix and the names of the configuration files are derived
// from it by the loader `cli.Cmd` makes with it: SHALE_DB_DSN, shale.yaml.
const Name = "shale"

// Config is what this app is configured with. Every role reads the same
// file and uses the sections that concern it.
type Config struct {
	// Server is the tenant API listener (`shale serve control`).
	Server config.ServerConfig `yaml:"server"`
	// Cluster is the cluster API listener (`shale serve cluster`), a separate
	// entry point on the internal network (§35.2).
	Cluster config.ServerConfig `yaml:"cluster"`
	Db      config.DbConfig     `yaml:"db"`
	Otel    config.OtelConfig   `yaml:"otel"`
	Watch   config.WatchConfig  `yaml:"watch"`

	// State is where every role keeps what it must not lose (§34.3):
	// `/var/lib/shale` by default, with a directory per role under it.
	State string `yaml:"state"`

	// Cp is the Control Plane address a host dials (§33.4): the tenant API
	// for producers and readers, the cluster API for nodes, relays and
	// satellites.
	Cp string `yaml:"cp"`
	// CaHash turns the first-contact pin into a check: sha256:<hex> of the
	// CA certificate.
	CaHash string `yaml:"ca_hash"`
	// Tenant is the tenant a producer or reader joins, implied in a
	// single-organization cluster.
	Tenant string `yaml:"tenant"`

	Control      ControlConfig      `yaml:"control"`
	Storage      StorageConfig      `yaml:"storage"`
	Producer     ProducerConfig     `yaml:"producer"`
	CameraWorker CameraWorkerConfig `yaml:"camera_worker"`
	Edge         EdgeConfig         `yaml:"edge"`
	Reader       ReaderConfig       `yaml:"reader"`
	Relay        RelayConfig        `yaml:"relay"`
	Satellite    SatelliteConfig    `yaml:"satellite"`
	// Export is the opt-in MP4 download endpoint on the tenant HTTP listener.
	Export ExportConfig `yaml:"export"`

	// Client is how this binary reaches a deployment when it is the CLI.
	Client ClientConfig `yaml:"client"`
	// Auth is who people are (§33.1): roster, which runs elsewhere.
	Auth AuthConfig `yaml:"auth"`
	// Audit is how long the trail is kept and where what leaves it goes
	// (§26.5): payday's policy, a window per kind of thing, applied by the
	// leader. Empty keeps everything.
	Audit config.AuditConfig `yaml:"audit"`

	// Dev is development mode (`--dev <dir>`): everything in one directory,
	// plaintext allowed, one directory sink (§34.7).
	Dev string `yaml:"dev"`
}

// CameraWorkerConfig configures the independent outbound machine role. Camera
// policies and passwords are supplied by CP-authorized execution providers.
type CameraWorkerConfig struct {
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	RetryInterval     time.Duration `yaml:"retry_interval"`
	LeaseSeconds      int64         `yaml:"lease_seconds"`
	DiscoveryInterval time.Duration `yaml:"discovery_interval"`
	DiscoveryTimeout  time.Duration `yaml:"discovery_timeout"`
	InitialNeighbors  bool          `yaml:"initial_neighbors"`
	// DHCPLeases opt in to read-only address hints from locally administered
	// dnsmasq files. Current network authority and endpoints still come from CP.
	DHCPLeases   []CameraDHCPLeaseConfig `yaml:"dhcp_leases"`
	Ffmpeg       string                  `yaml:"ffmpeg"`
	Ffprobe      string                  `yaml:"ffprobe"`
	CameraCAFile string                  `yaml:"camera_ca_file"`
}

type CameraDHCPLeaseConfig struct {
	Interface string `yaml:"interface"`
	File      string `yaml:"file"`
}

// EdgeConfig selects managed outbound roles. Policies, presets and credential
// material remain CP-owned. Nil Roles means both; an explicit empty list is invalid.
type EdgeConfig struct {
	Roles          []string                  `yaml:"roles"`
	RetryInterval  time.Duration             `yaml:"retry_interval"`
	StreamingCache *EdgeStreamingCacheConfig `yaml:"streaming_cache"`
}

// EdgeStreamingCacheConfig is opt-in and bounds only streaming credentials.
// MaxEntries defaults to 32; MaxAge must explicitly be between 1s and 300s.
type EdgeStreamingCacheConfig struct {
	MaxAge     time.Duration `yaml:"max_age"`
	MaxEntries int           `yaml:"max_entries"`
}

// ClientConfig is the CLI's connection (§32).
type ClientConfig struct {
	// Addr is the tenant API; ClusterAddr the cluster API. Either may be a
	// URL with scheme http (plaintext, development) or https.
	Addr        string `yaml:"addr"`
	ClusterAddr string `yaml:"cluster_addr"`
	// As is who the CLI calls as with the plain header, development only:
	// `@tenant/alias`.
	As string `yaml:"as"`
	// Token is sent as `Authorization: Bearer` on every call: a person's
	// key for Shale (`rt_…`, §33.1), which the tenant API takes.
	Token string `yaml:"token"`
	// CaFile is the CA to verify the CP against; the state directory's
	// bundle when empty.
	CaFile string `yaml:"ca_file"`
	// Web and ClusterWeb are where the two HTTP listeners answer -- the
	// sign-in endpoints -- when that is not the API's host two ports up:
	// an Ingress in front, e.g. https://shale.hday.dev and
	// https://ops.shale.hday.dev. Verified against the system's roots and
	// the CP's CA.
	Web        string `yaml:"web"`
	ClusterWeb string `yaml:"cluster_web"`
	// LoginFile is where `shale login --sso` keeps the login:
	// `<user config dir>/shale/login.json` when empty.
	LoginFile string `yaml:"login_file"`
}

// ControlConfig is the Control Plane's own settings.
type ControlConfig struct {
	// ClusterTenant is the alias of the tenant that holds cluster operators.
	ClusterTenant string `yaml:"cluster_tenant"`
	// Readopt is `manual` (default) or `auto` (§33.4).
	Readopt string `yaml:"readopt"`
	// Names are extra names the CP certificate carries, for hosts that dial
	// it by a name the CP cannot guess.
	Names []string `yaml:"names"`
	// External certificates for the CP's listeners, instead of the built-in
	// CA's (§33.5).
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	// AutoAdopt adopts every node, relay and satellite nobody knew as it
	// joins: anyone who reaches Join becomes a host of the cluster. It is
	// for a closed network and for development mode, which sets it for the
	// hosts in its own process. A known host with a new key is Readopt's.
	AutoAdopt bool `yaml:"auto_adopt"`
	// JoinLimit is a rate limit on Join per source address (§33.4), which
	// anybody may call; default 5 a second, 100 at once. A negative rate is
	// no limit.
	JoinLimit config.LimitConfig `yaml:"join_limit"`
	// JoinPendingMax is how many hosts of one kind may wait for adoption at
	// once, default 1000, and JoinPendingPerAddress how many of them may
	// have joined from one source address, default 100.
	JoinPendingMax        int `yaml:"join_pending_max"`
	JoinPendingPerAddress int `yaml:"join_pending_per_address"`
	// JoinPendingTTL is how long a host that waits for adoption and no
	// longer asks for it is kept; default 24 h.
	JoinPendingTTL time.Duration `yaml:"join_pending_ttl"`
	// ActorLimit is a rate limit per actor on both APIs, beside the
	// per-tenant one of `server.limit` (§35.1): a misbehaving host is
	// refused with RESOURCE_EXHAUSTED before its tenant is.
	ActorLimit config.LimitConfig `yaml:"actor_limit"`
	// Leader lease: how often the background jobs run.
	JobsEvery time.Duration `yaml:"jobs_every"`
	// DirectivesEvery is how often the leader compares the state with what
	// the nodes were told (§34.9); default 5 s.
	DirectivesEvery time.Duration `yaml:"directives_every"`
	// DnsSyncEvery is how often the leader reads the whole zone of a `dns`
	// address policy and repairs what differs (§34.10); default 10 min.
	// Between, it updates the names whose hosts changed every
	// directives_every.
	DnsSyncEvery time.Duration `yaml:"dns_sync_every"`
	// NodeDownAfter is how long a host may go unheard before it is down
	// (§27); default 30 s. Its laminae read as unavailable from then on and
	// placement stops offering its sinks, so a cluster whose heartbeats
	// cross a slow link raises it rather than flap.
	NodeDownAfter time.Duration `yaml:"node_down_after"`
	// RelayDownAfter is how long a relay may go unheard before it is down
	// (§39.2); default 6 s, three of its heartbeats. Its producers are
	// reassigned and `Live` stops naming it from then on. It goes with
	// `relay.heartbeat_interval`: raise both, keeping it at three
	// heartbeats or more, rather than flap.
	RelayDownAfter time.Duration `yaml:"relay_down_after"`
	// SatelliteDownAfter is how long a satellite may go unheard before it
	// is down (§41.2); default 6 s, three of its heartbeats. Its producers
	// are assigned another, or none, and upload to the nodes directly. It
	// goes with `satellite.heartbeat_interval`, as relay_down_after with
	// the relay's.
	SatelliteDownAfter time.Duration `yaml:"satellite_down_after"`
	// SinkAutoAdoptAfter is how long a sink whose node is down waits before
	// the node that reports it takes it over (§28.3); default 10 min.
	SinkAutoAdoptAfter time.Duration `yaml:"sink_auto_adopt_after"`
	// AllocationTTL replaces the derived `allocation_ttl` (§12.1): how long
	// an attempt and its put token stay valid without LaminaService.Renew.
	// Zero derives it from the set's link and profile, 22 min at the
	// defaults; a shorter one keeps put tokens short-lived, at the cost of
	// more renewals.
	AllocationTTL time.Duration `yaml:"allocation_ttl"`
	// CaRolloverBefore is how long before the active CA expires the leader
	// begins rolling it over (§33.5); default a year.
	CaRolloverBefore time.Duration `yaml:"ca_rollover_before"`
	// CaSettle is the least time each step of a CA rollover lasts (§33.5);
	// default 1 min. Every CP process reads the CA set again at half of it,
	// so each has read a step before the leader takes the next.
	CaSettle time.Duration `yaml:"ca_settle"`
}

// SinkConfig is one sink a node serves (§22.2).
type SinkConfig struct {
	Path string `yaml:"path"`
	// Capacity is required on a shared filesystem, e.g. "500GiB".
	Capacity string `yaml:"capacity"`
	// Device declares the device identity for a volume with no disk behind
	// it (a lab, a test); normally it is read from the block device.
	Device string `yaml:"device"`
	// ReadAhead is how many read chunks a read fetches past the one it is
	// sending (§17.3), 0 to 8; 0, the default, fetches each when needed.
	ReadAhead int `yaml:"read_ahead"`
	// DeviceWorkers is how many jobs the sink's device runs at once (§24),
	// 1 to 16; 1, the default, is one at a time, right for a single disk.
	// Sinks on one device, such as datasets of one ZFS pool, must agree.
	DeviceWorkers int `yaml:"device_workers"`
}

// StorageConfig is a Storage Node's own settings (§36.1, node scope).
type StorageConfig struct {
	// Addr is the data plane listener.
	Addr string `yaml:"addr"`
	// ControlAddr is the control API listener the CP dials (§35.7).
	ControlAddr string `yaml:"control_addr"`
	// Advertise overrides the address a node reports for its data plane, for
	// a container whose interfaces are not the host's. A name here is handed
	// out as it is (§34.10).
	Advertise string `yaml:"advertise"`
	// External certificate for the data plane, instead of the host
	// certificate, e.g. one a browser trusts for the console's Playback
	// (§33.5); both or neither, read again when the files change. The
	// control API keeps the host certificate.
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	// Http3 is `off` (the default) or `on`: the data plane over HTTP/3 as
	// well, on UDP at the same port, advertised with Alt-Svc (§35.6), which
	// browsers follow for the console's Playback and Export by themselves.
	// A UDP port the node cannot have leaves it serving TCP alone.
	Http3 string       `yaml:"http3"`
	Sinks []SinkConfig `yaml:"sinks"`

	PartSize        string `yaml:"part_size"`
	MaxUploads      int    `yaml:"max_uploads"`
	UploadsPerActor int    `yaml:"uploads_per_actor"`
	PartBufferPool  string `yaml:"part_buffer_pool"`
	ReadChunk       string `yaml:"read_chunk"`
	// GcInterval is how often a sink under pressure gets a GC round (1 min).
	GcInterval        time.Duration `yaml:"gc_interval"`
	MaxReadSessions   int           `yaml:"max_read_sessions"`
	SessionsPerActor  int           `yaml:"sessions_per_actor"`
	ReadBacklog       int           `yaml:"read_backlog"`
	EventReplayWindow time.Duration `yaml:"event_replay_window"`
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	GcPage            int           `yaml:"gc_page"`
	GcProposalFactor  float64       `yaml:"gc_proposal_factor"`
	TokenSkew         time.Duration `yaml:"token_skew"`
	SweepInterval     time.Duration `yaml:"sweep_interval"`
	// Watermarks as fractions of capacity (§21.1): 0.03 / 0.05 / 0.08.
	WatermarkCritical float64 `yaml:"watermark_critical"`
	WatermarkLow      float64 `yaml:"watermark_low"`
	WatermarkTarget   float64 `yaml:"watermark_target"`
	// Buffered forces buffered I/O even where O_DIRECT works.
	Buffered bool `yaml:"buffered"`
}

// SourceConfig is one camera a producer records (§38.3): tier 1 is the
// structured fields, tier 2 the options passed through, tier 3 a command of
// your own whose stdout is fragmented MP4.
type SourceConfig struct {
	// Alias of the Source row; registered from this configuration when
	// missing (§38.4).
	Alias string `yaml:"alias"`
	Name  string `yaml:"name"`
	// Input: `v4l2:/dev/video0`, `rtsp://...`, `file:/path.mp4`, or `push`
	// for a stream a process on this host writes to `producer.push`
	// (§38.9).
	Input           string                 `yaml:"input"`
	InputCredential *camera.CredentialRef  `yaml:"input_credential,omitempty"`
	Scope           camera.EnrollmentScope `yaml:"scope,omitempty"`
	Onvif           *OnvifConfig           `yaml:"onvif,omitempty"`
	Labels          map[string]string      `yaml:"labels,omitempty"`
	// Kind of a pushed stream: `mp4` (the default), or `raw` for frames
	// that are not video, cut at frame boundaries (§38.9).
	Kind string `yaml:"kind"`
	// ContentType of a raw source's laminae, e.g. `application/x-mcap`,
	// told to the CP for whoever reads them (§38.9).
	ContentType string `yaml:"content_type"`
	// Format is what the camera delivers: mjpeg | yuyv | h264 | h265.
	Format string `yaml:"format"`
	Size   string `yaml:"size"`
	Fps    int    `yaml:"fps"`
	// Capture is the tool that runs the camera: `ffmpeg` (the default) or
	// `gstreamer`, for a V4L2 camera on the Raspberry Pi's encoder, with
	// its microphone (`audio.device`) or without (§38.3).
	Capture string `yaml:"capture"`
	// Encoder: auto | h264_v4l2m2m | h264_vaapi | h264_qsv | h264_nvenc |
	// libx264 | copy; under `capture: gstreamer` auto | v4l2h264enc |
	// x264enc | copy.
	Encoder string `yaml:"encoder"`
	// MaxBitrate is the declared ceiling, e.g. "4Mbps", or "auto" (§38.5).
	MaxBitrate string `yaml:"max_bitrate"`
	// KeyframeInterval, e.g. "2s"; negotiated, 2 s by default.
	KeyframeInterval time.Duration `yaml:"keyframe_interval"`
	Audio            *AudioConfig  `yaml:"audio"`
	// Controls are V4L2 controls set on a `v4l2:` device before every
	// capture start, by v4l2-ctl's names, e.g. `exposure_dynamic_framerate:
	// 0` so a Logitech camera keeps its frame rate in low light (§38.3).
	Controls map[string]string `yaml:"controls"`
	// Idle skips the segments of a scene that has been dark for
	// `dark_after` (10 min) until it is lit again (§38.10); absent, every
	// segment is stored.
	Idle *IdleConfig `yaml:"idle"`
	// Tier 2.
	EncoderOptions  map[string]string `yaml:"encoder_options"`
	ExtraInputArgs  []string          `yaml:"extra_input_args"`
	ExtraOutputArgs []string          `yaml:"extra_output_args"`
	// Tier 3: run with `sh -c`; stdout must be fragmented MP4 (§38.3).
	Command string `yaml:"command"`
	// Zone label (§7).
	Zone string `yaml:"zone"`
}

// OnvifConfig selects a standard media profile for a camera-derived ceiling.
type OnvifConfig struct {
	Endpoint      string                `yaml:"endpoint"`
	ProfileToken  string                `yaml:"profile_token"`
	CredentialRef *camera.CredentialRef `yaml:"credential_ref,omitempty"`
}

// CredentialStoreConfig selects CP delivery or an explicit standalone private
// store. A directory selects the legacy file provider; CP never falls back to it.
type CredentialStoreConfig struct {
	Directory string `yaml:"directory"`
	Provider  string `yaml:"provider"`
}

// SourceCatalogConfig chooses where a Producer reads initial capture intent.
// CP access uses the Producer's adopted machine connection, never a person token.
type SourceCatalogConfig struct {
	Provider     string        `yaml:"provider"`
	Assignment   string        `yaml:"assignment"`
	PollInterval time.Duration `yaml:"poll_interval"`
}

// IdleConfig is a source's `idle:` (§38.10).
type IdleConfig struct {
	// DarkAfter is how long the scene stays dark before its segments are
	// skipped; 10 minutes by default.
	DarkAfter time.Duration `yaml:"dark_after"`
	// Threshold is the luma, as a fraction of full scale (0.10 by
	// default), at or below which a pixel is dark; a frame is dark when
	// 98% of its pixels are.
	Threshold float64 `yaml:"threshold"`
}

// AudioConfig is a source's audio (§38.3): absent, a camera's own audio is
// recorded as the camera sends it, and a USB camera has none.
type AudioConfig struct {
	// Device is a microphone, e.g. `alsa:hw:1`, or the path of its USB
	// port, `alsa:/dev/snd/by-path/…`, resolved to its card at every start;
	// recorded in place of the camera's audio.
	Device string `yaml:"device"`
	// Bitrate, e.g. "64kbps": what a microphone is encoded at, and the
	// Opus track written beside the archive's for live (§38.7).
	Bitrate string `yaml:"bitrate"`
	// Codec: copy (the default for a camera's audio), aac (the default for
	// a microphone), opus (one track for the archive and live both), or
	// none. copy and aac get an Opus track beside them (§38.7).
	Codec string `yaml:"codec"`
}

// AuthConfig is how people are known (§33.1).
type AuthConfig struct {
	// Roster is the identity store: an external roster's address and the
	// key -- or the tenant keys -- this deployment acts with, or nothing,
	// which runs roster in the control plane's process on its own database
	// (§34.7).
	Roster identity.Config `yaml:"roster"`
	// Operators says that what people may change is what roster grants
	// them, and whose people operate the cluster, rather than the people of
	// `control.cluster_tenant` (§33.1). Set, every person of a tenant
	// reads, and calls the rest as far as a role at roster covers it.
	Operators identity.OperatorsConfig `yaml:"operators"`
	// Company is how long who is of the company -- whom a site said
	// COMPANY shows its cameras: a proved address at a mail domain the
	// tenant names at roster -- is believed (§33.1).
	Company identity.CompanyConfig `yaml:"company"`
	// Oidc is the issuer people sign in through (§33.1): each HTTP listener
	// is a relying party of it, and the CLI signs operators in with its
	// device flow.
	Oidc sso.Config `yaml:"oidc"`
	// SsoOnly refuses a password: `POST /session` with one is answered
	// with a refusal, and the console draws only the issuer's button.
	// Requires `auth.oidc`.
	SsoOnly bool `yaml:"sso_only"`
	// Delegation is which apps may view on their people's behalf (§33.8).
	// Requires `auth.oidc` and `auth.operators`.
	Delegation DelegationConfig `yaml:"delegation"`
}

// ProducerConfig is a producer's own settings (§36.1, producer scope).
type ProducerConfig struct {
	// Set is the alias of the set this producer records; registered from
	// this configuration when missing and the producer is adopted for it.
	Set     string              `yaml:"set"`
	Sources []SourceConfig      `yaml:"sources"`
	Catalog SourceCatalogConfig `yaml:"catalog"`
	// Retain is `committed` (default), the whole segment in RAM until the
	// node's 201; `written`, only what is above the offset the node last
	// reported durable: less RAM, and a segment whose node dies is cut
	// short there rather than sent elsewhere (§12.2); or `accepted`, only
	// what the satellite has not said it holds: the satellite delivers the
	// segment, and what it holds is lost if it dies (§41.9). Without a
	// satellite, `accepted` is `committed`.
	Retain string `yaml:"retain"`
	// Upload mode proposal: `live` or `buffered`.
	Mode              string        `yaml:"mode"`
	SegmentDuration   time.Duration `yaml:"segment_duration"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	AbandonTimeout    time.Duration `yaml:"abandon_timeout"`
	AllocationHorizon time.Duration `yaml:"allocation_horizon"`
	// DrainTimeout bounds a stopped managed source's upload FIFO, at most 5m.
	DrainTimeout     time.Duration `yaml:"drain_timeout"`
	ResumeTimeout    time.Duration `yaml:"resume_timeout"`
	RetryAfterCap    time.Duration `yaml:"retry_after_cap"`
	PlacementRetries int           `yaml:"placement_retries"`
	// Http3 is when uploads take a node's HTTP/3 (§35.6): `off` (the
	// default), TCP as before; `auto`, HTTP/3 to a node that says it
	// serves it, with TCP for a while after a handshake that fails; `on`,
	// HTTP/3 to every node from the first request, with the same fallback.
	Http3 string `yaml:"http3"`
	// UploadVia is the path uploads take (§41.5): `direct` (the default),
	// to the node an allocation names, as before; `satellite`, through the
	// satellite the CP assigns, and directly while none is assigned;
	// `auto`, as `satellite`, and directly for a while after the satellite
	// cannot be reached.
	UploadVia string `yaml:"upload_via"`
	// LiveFeed is who feeds the relay a source whose live uploads go
	// through the satellite (§41.8): `auto` (the default), the satellite,
	// from the upload, wherever it can, so the uplink carries the stream
	// once; `producer`, the producer's own tee, as before satellites. Only
	// `upload_via: satellite` or `auto` makes it matter.
	LiveFeed string `yaml:"live_feed"`
	// Uplink is the link's capacity, e.g. "20Mbps", for the link check.
	Uplink string `yaml:"uplink"`
	// Buffer is the RAM budget for segments not yet stored, e.g. "512MiB"
	// (§16): under `committed` the fleet's segments in flight, sources ×
	// max_bitrate × segment_duration, plus headroom; under `written` about
	// a part per source, plus whatever an outage makes wait whole.
	Buffer            string        `yaml:"buffer"`
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	// Ffmpeg is the capture binary; `ffmpeg` on PATH by default.
	Ffmpeg      string                `yaml:"ffmpeg"`
	Ffprobe     string                `yaml:"ffprobe"`
	Credentials CredentialStoreConfig `yaml:"credentials"`
	// FragmentDuration bounds a fragment of what every source records, e.g.
	// "100ms" (200 ms when unset). Live does not wait for it where a capture
	// has a live output of its own (§38.7); where it has none, and through a
	// satellite, it is about how far behind the camera a viewer is.
	FragmentDuration time.Duration `yaml:"fragment_duration"`
	// Gstreamer is gst-launch, for the sources with `capture: gstreamer`
	// (§38.3); `gst-launch-1.0` on PATH by default.
	Gstreamer string `yaml:"gstreamer"`
	// Demo records this many sources of a picture and a tone ffmpeg draws
	// for itself, beside whatever `sources` lists (§38.1): a tutorial or a
	// walk-through that has no camera to hand. `--demo` on `serve producer`
	// sets it.
	Demo int `yaml:"demo"`
	// Push is the listener pushed sources are written to (§38.9):
	// `unix:/run/shale/push.sock` or `tcp://127.0.0.1:7450`. Off when
	// empty. PushIdle is how long a pushed stream may carry nothing
	// before its open segment closes as stopped (30 s).
	Push     string        `yaml:"push"`
	PushIdle time.Duration `yaml:"push_idle"`
	// Audio is the audio of every source that says nothing of its own
	// (§38.3): the cameras a catalog hands this producer, and sources here
	// without an `audio`. Only `{codec: none}`, which records no sound;
	// absent, each camera's own audio is recorded.
	Audio *AudioConfig `yaml:"audio"`
}

// ReaderConfig is the reader agent's own settings (§33.4). Its `cp` is
// the tenant API's gRPC address (`server.addr`), not its HTTP listener.
type ReaderConfig struct {
	// Addr is the plaintext localhost listener a media server would use.
	// Not built: a reader with it set refuses to start.
	Addr string `yaml:"addr"`
	// HeartbeatInterval is how often the reader says it is there; 30 s.
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	// CpCa is a CA trusted explicitly for the CP's server certificate,
	// beside the bundle pinned at first contact: `system` for the system's
	// roots, or the path of a PEM file. For a CP whose `control.cert_file`
	// comes from a public or corporate CA (§33.5). Empty pins.
	CpCa string `yaml:"cp_ca"`
}

// RelayConfig is a relay's own settings (§39).
type RelayConfig struct {
	IngestAddr string `yaml:"ingest_addr"`
	WhepAddr   string `yaml:"whep_addr"`
	// Advertise overrides the host of both addresses the relay reports,
	// keeping the ports bound.
	Advertise string `yaml:"advertise"`
	// WhepAdvertise is the WHEP address reported instead, a host or
	// host:port, e.g. the name a browser-trusted certificate carries
	// (§39.4). Its port, when it has one, is the one handed out.
	WhepAdvertise string `yaml:"whep_advertise"`
	// External certificate for the WHEP listener, instead of the host
	// certificate, which browsers do not trust; both or neither, read
	// again when the files change. Ingest keeps the host certificate
	// (§33.5).
	WhepCertFile    string        `yaml:"whep_cert_file"`
	WhepKeyFile     string        `yaml:"whep_key_file"`
	IdleStop        time.Duration `yaml:"idle_stop"`
	MaxViewers      int           `yaml:"max_viewers"`
	ViewersPerActor int           `yaml:"viewers_per_actor"`
	// RewindBudget bounds what the recent windows of every source hold
	// together, e.g. "1GiB", the default (§39.5).
	RewindBudget string `yaml:"rewind_budget"`
	// Ice servers, e.g. "stun:stun.l.google.com:19302".
	Ice []string `yaml:"ice"`
	// Public IPs to announce as host candidates, for a relay behind NAT.
	Nat1To1 []string `yaml:"nat_1to1"`
	// The UDP port range for ICE.
	UdpPortMin int `yaml:"udp_port_min"`
	UdpPortMax int `yaml:"udp_port_max"`
	// HeartbeatInterval is how often the relay reports to the CP (§39.2);
	// default 2 s, a third of `control.relay_down_after`.
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
}

// SatelliteConfig is a satellite's own settings (§41).
type SatelliteConfig struct {
	// InProcess is whether `shale serve all` runs a satellite beside its
	// node and relay (§41.10); true by default. `serve satellite` does not
	// read it.
	InProcess *bool `yaml:"in_process"`
	// Addr is the upload listener producers dial (§41.3), ":7460" by
	// default: HTTPS with the host certificate, HTTP/1.1 and HTTP/2, a
	// producer's client certificate required. Under `serve all --dev` it
	// is a port of loopback the system picks, unless it is set here.
	Addr string `yaml:"addr"`
	// Advertise overrides the address the satellite reports for it, for a
	// container whose interfaces are not the host's; a name here is handed
	// out as it is (§34.10).
	Advertise string `yaml:"advertise"`
	// MemoryBudget is the one budget of what the satellite holds of
	// producers' bytes, e.g. "256MiB", the default (§41.4): the retained
	// pool takes retained_budget of it, and the in-flight pool the rest,
	// request_buffer for each request passing through. Over it, a request
	// is refused 503 with Retry-After, as a busy node refuses one.
	MemoryBudget string `yaml:"memory_budget"`
	// Accept is whether the satellite takes `retain: accepted` (§41.9);
	// true by default. False passes those requests through as under
	// `committed`, and the in-flight pool has the whole memory_budget.
	Accept *bool `yaml:"accept"`
	// RetainedBudget is the retained pool's part of memory_budget, e.g.
	// "128MiB": the bytes of segments taken under `retain: accepted` and
	// not yet delivered. Half of memory_budget by default.
	RetainedBudget string `yaml:"retained_budget"`
	// RetainedPerProducer caps one producer's share of the retained pool,
	// e.g. "64MiB"; by default a producer's share is the pool over the
	// producers using it, and nothing more bounds it.
	RetainedPerProducer string `yaml:"retained_per_producer"`
	// RequestBuffer is the buffer one request's body is copied through on
	// its way to the node, e.g. "256KiB", the default: what a request
	// costs the in-flight pool.
	RequestBuffer string `yaml:"request_buffer"`
	// HeartbeatInterval is how often the satellite reports to the CP and
	// learns the producers it serves (§41.2); default 2 s, a third of
	// `control.satellite_down_after`.
	HeartbeatInterval time.Duration `yaml:"heartbeat_interval"`
	// TokenSkew is the clock skew a put token's expiry is allowed (§33.2);
	// 1 min, as a node's.
	TokenSkew time.Duration `yaml:"token_skew"`
}

// StateDir is the directory a role keeps its state in (§34.3).
func (c Config) StateDir(role string) string {
	base := c.State
	if base == "" {
		if c.Dev != "" {
			base = c.Dev
		} else {
			base = "/var/lib/shale"
		}
	}

	return filepath.Join(base, role)
}

// IsDev is whether this process runs in development mode.
func (c Config) IsDev() bool { return c.Dev != "" }
