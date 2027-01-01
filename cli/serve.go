package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lesomnus/otx/log"
	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/cfg"
	"github.com/lesomnus/xli/flg"
	entschema "github.com/protobuf-orm/ent/dialect/sql/schema"
	"golang.org/x/sync/errgroup"

	"github.com/lesomnus/payday/spin"
	"github.com/lesomnus/payday/valid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/camera"
	"github.com/lesomnus/shale/camera/credential"
	credentialcp "github.com/lesomnus/shale/camera/credential/cp"
	cameradiscovery "github.com/lesomnus/shale/camera/discovery"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/cameraworker"
	entmigrate "github.com/lesomnus/shale/internal/ent/migrate"
	"github.com/lesomnus/shale/internal/h3"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/producer"
	"github.com/lesomnus/shale/internal/reader"
	"github.com/lesomnus/shale/internal/relay"
	"github.com/lesomnus/shale/internal/satellite"
	"github.com/lesomnus/shale/internal/storage"
	"github.com/lesomnus/shale/server/pd"
	catalog "github.com/lesomnus/shale/source"
	catalogcp "github.com/lesomnus/shale/source/cp"
)

// NewCmdServe is `shale serve <role>` (§34.1): one binary, one command per
// role. `control` and `cluster` are separate entry points, not one server
// with a flag; `all` serves both on separate listeners with a node, a
// relay and a satellite in the same process.
func NewCmdServe(c *cmd.Config, l *cfg.Loader[cmd.Config]) *xli.Command {
	common := func() flg.Flags {
		return flg.Flags{
			cfg.Bind(l, &c.Cp, &flg.String{Name: "cp", Brief: "the control plane address this host dials"}),
			&flg.String{Name: "dev", Brief: "development mode: everything under this directory, plaintext allowed"},
			cfg.Bind(l, &c.State, &flg.String{Name: "state", Brief: "the state directory (/var/lib/shale)"}),
		}
	}
	apply := func(self *xli.Command) {
		// Not bound: ApplyDev fills many fields, most only where they are empty.
		if v, ok := flg.Find[string](self, "dev"); ok && v != "" {
			ApplyDev(c, v)
		}
	}

	return &xli.Command{
		Name:  "serve",
		Brief: "run service roles",

		Commands: []*xli.Command{
			{
				Name: "control", Brief: "the Control Plane's tenant API", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveControlPlane(ctx, c, []cmd.Surface{cmd.SurfaceTenant}, false)
				}),
			},
			{
				Name: "cluster", Brief: "the Control Plane's cluster API", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveControlPlane(ctx, c, []cmd.Surface{cmd.SurfaceCluster}, false)
				}),
			},
			{
				Name: "storage", Brief: "a Storage Node", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					ctx, done, err := Telemetry(ctx, c)
					if err != nil {
						return err
					}
					defer done()
					nc, err := storageConfig(c)
					if err != nil {
						return err
					}
					n, err := storage.New(nc)
					if err != nil {
						return err
					}
					return n.Run(ctx)
				}),
			},
			{
				Name: "producer", Brief: "a Producer: records the cameras of one set and uploads them",
				Flags: append(common(), cfg.Bind(l, &c.Producer.Demo, &flg.Int{Name: "demo", Brief: "no cameras: record this many patterns ffmpeg draws for itself (§38.1)"})),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveProducer(ctx, c)
				}),
			},
			{
				Name: "camera-worker", Brief: "an outbound camera Worker with its own adopted machine identity", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveEdge(ctx, c, []string{"worker"})
				}),
			},
			{
				Name: "edge", Brief: "managed camera Worker and Producer roles in one process", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveEdge(ctx, c, nil)
				}),
			},
			{
				Name: "reader", Brief: "the Reader agent beside a media server", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveReader(ctx, c)
				}),
			},
			{
				Name: "relay", Brief: "a Relay: live streams to viewers over WebRTC", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveRelay(ctx, c)
				}),
			},
			{
				Name: "satellite", Brief: "a Satellite: producers upload through it to the Storage Nodes", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return serveSatellite(ctx, c)
				}),
			},
			{
				Name: "all", Brief: "control, cluster, one Storage Node, one Relay, and one Satellite in one process", Flags: common(),
				Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, _ xli.Next) error {
					apply(self)
					return ServeAll(ctx, c, nil)
				}),
			},
		},

		Handler: xli.RequireSubcommand(),
	}
}

// CameraWorkerConfig is exported so combined-role hosts can inject a CP-backed
// executor without giving the Worker a Producer's identity or local passwords.
func CameraWorkerConfig(c *cmd.Config) cameraworker.Config {
	worker := cameraworker.Config{StateDir: c.StateDir("camera-worker"), Cp: c.Cp, CaHash: c.CaHash, Tenant: c.Tenant, Dev: c.IsDev(), HeartbeatInterval: c.CameraWorker.HeartbeatInterval, RetryInterval: c.CameraWorker.RetryInterval, LeaseSeconds: c.CameraWorker.LeaseSeconds, DiscoveryInterval: c.CameraWorker.DiscoveryInterval, DiscoveryTimeout: c.CameraWorker.DiscoveryTimeout, Log: slog.Default()}
	var initial cameradiscovery.InitialProviders
	if c.CameraWorker.InitialNeighbors {
		initial = append(initial, cameradiscovery.NeighborObservations{Source: cameradiscovery.SystemNeighbors{}})
	}
	if len(c.CameraWorker.DHCPLeases) > 0 {
		files := make(cameradiscovery.DNSMasqLeaseFiles, len(c.CameraWorker.DHCPLeases))
		for i, file := range c.CameraWorker.DHCPLeases {
			files[i] = cameradiscovery.DNSMasqLeaseFile{Interface: file.Interface, Path: file.File}
		}
		initial = append(initial, cameradiscovery.DHCPObservations{Source: files})
	}
	if len(initial) == 1 {
		worker.InitialObservations = initial[0]
	} else if len(initial) > 1 {
		worker.InitialObservations = initial
	}
	return worker
}

// serveControlPlane serves the given surfaces; `all` says which defaults
// the listeners take.
func serveControlPlane(ctx context.Context, c *cmd.Config, surfaces []cmd.Surface, all bool) error {
	ctx, done, err := Telemetry(ctx, c)
	if err != nil {
		return err
	}
	defer done()

	s, err := cmd.Build(ctx, *c)
	if err != nil {
		return err
	}
	defer cmd.Stop.Close(ctx, s.Close)

	if c.Db.Migrate {
		if err := Migrate(ctx, s); err != nil {
			return err
		}
	} else if err := valid.Store(ctx, s.Db, s.Dialect, pd.App); err != nil {
		// What the store says of itself, before its shape: whose it is, and
		// which payday migrated it.
		return err
	} else if err := entschema.Check(ctx, s.Db, s.Dialect, entmigrate.Tables); err != nil {
		return err
	}
	if err := initialized(ctx, s); err != nil {
		return err
	}
	if err := s.Prepare(ctx); err != nil {
		return err
	}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return spin.Run(ctx, slices.Values(s.Spin)) })
	for _, surface := range surfaces {
		surface := surface
		l, err := net.Listen("tcp", c.ListenAddr(surface, all))
		if err != nil {
			return err
		}
		name := "tenant api"
		if surface == cmd.SurfaceCluster {
			name = "cluster api"
		}
		log.From(ctx).InfoContext(ctx, name, slog.String("addr", l.Addr().String()))
		g.Go(func() error { return s.Serve(ctx, surface, l) })
	}

	return g.Wait()
}

// Running is what ServeAll tells a caller once its listeners are up.
type Running struct {
	TenantAddr  string
	ClusterAddr string
	Node        *storage.Node
	// Satellite is the satellite of the process (§41.10), nil under
	// `satellite.in_process: false`; its Addr is bound once Ready is
	// closed.
	Satellite *satellite.Satellite
	CP        *cmd.Server
}

// ServeAll is §34.7: both APIs, a node, a relay, and a satellite in one
// process. `ready` is told the addresses once they are bound.
func ServeAll(ctx context.Context, c *cmd.Config, ready func(Running)) error {
	ctx, done, err := Telemetry(ctx, c)
	if err != nil {
		return err
	}
	defer done()

	s, err := cmd.Build(ctx, *c)
	if err != nil {
		return err
	}
	defer cmd.Stop.Close(ctx, s.Close)
	if c.Db.Migrate {
		if err := Migrate(ctx, s); err != nil {
			return err
		}
	} else if err := valid.Store(ctx, s.Db, s.Dialect, pd.App); err != nil {
		// What the store says of itself, before its shape: whose it is, and
		// which payday migrated it.
		return err
	} else if err := entschema.Check(ctx, s.Db, s.Dialect, entmigrate.Tables); err != nil {
		return err
	}
	if err := initialized(ctx, s); err != nil {
		return err
	}
	if err := s.Prepare(ctx); err != nil {
		return err
	}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return spin.Run(ctx, slices.Values(s.Spin)) })

	tl, err := net.Listen("tcp", c.ListenAddr(cmd.SurfaceTenant, true))
	if err != nil {
		return err
	}
	cl, err := net.Listen("tcp", c.ListenAddr(cmd.SurfaceCluster, true))
	if err != nil {
		return err
	}
	log.From(ctx).InfoContext(ctx, "tenant api", slog.String("addr", tl.Addr().String()))
	log.From(ctx).InfoContext(ctx, "cluster api", slog.String("addr", cl.Addr().String()))
	g.Go(func() error { return s.Serve(ctx, cmd.SurfaceTenant, tl) })
	g.Go(func() error { return s.Serve(ctx, cmd.SurfaceCluster, cl) })

	// The node in the same process dials the cluster listener, on loopback
	// when it listens on every interface.
	nc, err := storageConfig(c)
	if err != nil {
		return err
	}
	if nc.Cp == "" {
		nc.Cp = inProcessCp(c, cl.Addr().String())
	}
	n, err := storage.New(nc)
	if err != nil {
		return err
	}
	// The satellite, as the relay, dials the same listener (§41.10).
	var sat *satellite.Satellite
	if sc, ok, err := inProcessSatelliteConfig(c, cl.Addr().String()); err != nil {
		return err
	} else if ok {
		if sat, err = satellite.New(sc); err != nil {
			return err
		}
	}
	if ready != nil {
		ready(Running{TenantAddr: tl.Addr().String(), ClusterAddr: cl.Addr().String(), Node: n, Satellite: sat, CP: s})
	}
	g.Go(func() error {
		// Give the listeners a moment; the join loop retries anyway.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(200 * time.Millisecond):
		}

		return n.Run(ctx)
	})

	if relayInProcess != nil {
		g.Go(func() error { return relayInProcess(ctx, c, cl.Addr().String()) })
	}
	if sat != nil {
		g.Go(func() error {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(200 * time.Millisecond):
			}

			return sat.Run(ctx)
		})
	}

	return g.Wait()
}

// inProcessCp is the cluster listener of `serve all` as the hosts in its
// process dial it (§34.7): on loopback when it listens on every
// interface, so the address resolver hands them loopback for each other
// (§34.10).
func inProcessCp(c *cmd.Config, clusterAddr string) string {
	scheme := "https://"
	if c.IsDev() {
		scheme = "http://"
	}
	addr := clusterAddr
	if host, port, err := net.SplitHostPort(addr); err == nil {
		if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
			addr = net.JoinHostPort("127.0.0.1", port)
		}
	}

	return scheme + addr
}

// storageConfig maps the file onto the node's settings.
func storageConfig(c *cmd.Config) (storage.Config, error) {
	sc := c.Storage
	http3, err := http3On(sc.Http3)
	if err != nil {
		return storage.Config{}, err
	}
	cfg := storage.Config{
		StateDir:          c.StateDir("storage"),
		Cp:                c.Cp,
		CaHash:            c.CaHash,
		Dev:               c.IsDev(),
		Addr:              sc.Addr,
		ControlAddr:       sc.ControlAddr,
		Advertise:         sc.Advertise,
		CertFile:          sc.CertFile,
		KeyFile:           sc.KeyFile,
		HTTP3:             http3,
		HeartbeatInterval: sc.HeartbeatInterval,
		EventReplayWindow: sc.EventReplayWindow,
		SweepInterval:     sc.SweepInterval,
		GcInterval:        sc.GcInterval,
		TokenSkew:         sc.TokenSkew,
		GcPage:            sc.GcPage,
		GcProposalFactor:  sc.GcProposalFactor,
		Log:               slog.Default(),
	}
	if c.IsDev() {
		if cfg.Addr == "" {
			cfg.Addr = "127.0.0.1:7410"
		}
		if cfg.ControlAddr == "" {
			cfg.ControlAddr = "127.0.0.1:7411"
		}
	}
	cfg.Limits = storage.DefaultLimits
	// A size that does not parse is refused, as a satellite's is: falling
	// back to the default would hide the typo.
	if v, err := storageSize("storage.part_size", sc.PartSize); err != nil {
		return cfg, err
	} else if v > 0 {
		cfg.Limits.PartSize = int(v)
	}
	if v, err := storageSize("storage.part_buffer_pool", sc.PartBufferPool); err != nil {
		return cfg, err
	} else if v > 0 {
		cfg.Limits.PartBufferPool = v
	}
	cfg.Limits.Buffered = sc.Buffered
	if v, err := storageSize("storage.read_chunk", sc.ReadChunk); err != nil {
		return cfg, err
	} else if v > 0 {
		cfg.Limits.ReadChunk = int(v)
	}
	if sc.ReadBacklog > 0 {
		cfg.Caps[storage.ClassRead] = sc.ReadBacklog
	}
	if sc.MaxUploads > 0 {
		cfg.Limits.MaxUploads = sc.MaxUploads
	}
	if sc.UploadsPerActor > 0 {
		cfg.Limits.UploadsPerActor = sc.UploadsPerActor
	}
	if sc.MaxReadSessions > 0 {
		cfg.Limits.MaxReadSessions = sc.MaxReadSessions
	}
	if sc.SessionsPerActor > 0 {
		cfg.Limits.SessionsPerActor = sc.SessionsPerActor
	}
	cfg.Marks = storage.DefaultWatermarks
	for _, m := range []struct {
		key string
		v   float64
		to  *float64
	}{
		{"storage.watermark_critical", sc.WatermarkCritical, &cfg.Marks.Critical},
		{"storage.watermark_low", sc.WatermarkLow, &cfg.Marks.Low},
		{"storage.watermark_target", sc.WatermarkTarget, &cfg.Marks.Target},
	} {
		if m.v == 0 {
			continue
		}
		// Fractions of capacity (§21.1): 5, meant as 5%, would never be met.
		if !(m.v > 0 && m.v < 1) {
			return cfg, fmt.Errorf("%s: %v is not a fraction between 0 and 1", m.key, m.v)
		}
		*m.to = m.v
	}
	if cfg.Marks.Critical > cfg.Marks.Low || cfg.Marks.Low > cfg.Marks.Target {
		return cfg, fmt.Errorf("storage: watermarks critical %v, low %v, target %v are not in that order", cfg.Marks.Critical, cfg.Marks.Low, cfg.Marks.Target)
	}
	for i, s := range sc.Sinks {
		// A capacity that does not parse is not "none declared": the sink
		// would count the whole filesystem as its own (§22.2).
		capacity, err := storageSize(fmt.Sprintf("storage.sinks[%d] (%s): capacity", i, s.Path), s.Capacity)
		if err != nil {
			return cfg, err
		}
		cfg.Sinks = append(cfg.Sinks, storage.SinkConfig{Path: s.Path, Capacity: capacity, Device: s.Device, ReadAhead: s.ReadAhead, DeviceWorkers: s.DeviceWorkers})
	}

	return cfg, nil
}

// storageSize reads one of the node's sizes: zero when the key is absent,
// and an error naming the key for what is not a size or is negative.
func storageSize(key, v string) (int64, error) {
	n, err := storage.ParseCapacity(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s: %q is not a size", key, v)
	}

	return n, nil
}

// http3On reads `storage.http3`: off unless it says on (§35.6). On, the
// node answers with Alt-Svc, and browsers take the console's reads to
// HTTP/3 by themselves, which is the operator's to choose.
func http3On(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "on", "true":
		return true, nil
	case "", "off", "false":
		return false, nil
	}

	return false, fmt.Errorf("storage.http3: %q: on or off", v)
}

// serveProducer is `shale serve producer` (§38).
func serveProducer(ctx context.Context, c *cmd.Config) error {
	ctx, done, err := Telemetry(ctx, c)
	if err != nil {
		return err
	}
	defer done()
	cfg, err := ProducerConfig(c)
	if err != nil {
		return err
	}
	for {
		p, err := producer.New(cfg)
		if err != nil {
			return err
		}
		// Said where it is found; it is another producer from here on.
		if err := p.Run(ctx); !errors.Is(err, producer.ErrReplaced) {
			return err
		}
	}
}

// ProducerConfig maps the file onto the producer's settings.
func ProducerConfig(c *cmd.Config) (producer.Config, error) {
	pc := c.Producer
	catalogMode := strings.ToLower(pc.Catalog.Provider)
	if catalogMode != "" && catalogMode != "static" && catalogMode != "file" && catalogMode != "cp" {
		return producer.Config{}, errors.New("producer.catalog.provider: static, file or cp")
	}
	if pc.Catalog.PollInterval < 0 || (catalogMode != "cp" && (pc.Catalog.Assignment != "" || pc.Catalog.PollInterval != 0)) {
		return producer.Config{}, errors.New("catalog assignment/poll settings require the CP provider")
	}
	cfg := producer.Config{
		StateDir:          c.StateDir("producer"),
		Cp:                c.Cp,
		CaHash:            c.CaHash,
		Dev:               c.IsDev(),
		Tenant:            c.Tenant,
		Ffmpeg:            pc.Ffmpeg,
		Gst:               pc.Gstreamer,
		Push:              pc.Push,
		PushIdle:          pc.PushIdle,
		Retain:            pc.Retain,
		SegmentDuration:   pc.SegmentDuration,
		IdleTimeout:       pc.IdleTimeout,
		AbandonTimeout:    pc.AbandonTimeout,
		AllocationHorizon: pc.AllocationHorizon,
		DrainTimeout:      pc.DrainTimeout,
		HeartbeatInterval: pc.HeartbeatInterval,
		Log:               slog.Default(),
	}
	cfg.Ffprobe = pc.Ffprobe
	if a := pc.Audio; a != nil {
		if a.Device != "" || a.Bitrate != "" {
			return cfg, errors.New("producer.audio takes only codec: none; a microphone or a bitrate is a source's own audio")
		}
		cfg.Audio = &producer.AudioConfig{Codec: a.Codec}
	}
	centralCredentials := pc.Credentials.Provider == credentialcp.Name || pc.Credentials.Provider == "" && pc.Credentials.Directory == "" && catalogMode == "cp"
	if centralCredentials && pc.Credentials.Directory != "" {
		return cfg, errors.New("CP credentials cannot select a local directory")
	}
	if centralCredentials {
		cfg.AuthProviderFactory = func(ctx context.Context, session producer.SourceSession) (camera.AuthProvider, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return credentialcp.New(session.Conn, credentialcp.Options{Role: credentialcp.Producer, Scope: camera.EnrollmentScope{TenantID: session.TenantID, SetID: session.SetID, ProducerID: session.ProducerID}})
		}
	} else if pc.Credentials.Directory != "" {
		cfg.AuthProvider = credential.FileProvider{Dir: pc.Credentials.Directory, Name: pc.Credentials.Provider}
	} else if pc.Credentials.Provider != "" {
		return cfg, errors.New("standalone credential providers require an explicit directory")
	}
	cfg.Upload = producer.UploadConfig{ResumeTimeout: pc.ResumeTimeout, RetryAfterCap: pc.RetryAfterCap, PlacementRetries: pc.PlacementRetries}
	mode, err := h3.ParseMode(pc.Http3)
	if err != nil {
		return cfg, fmt.Errorf("producer.http3: %w", err)
	}
	cfg.Upload.HTTP3 = mode
	via, err := producer.ParseVia(pc.UploadVia)
	if err != nil {
		return cfg, fmt.Errorf("producer.upload_via: %w", err)
	}
	cfg.Upload.Via = via
	feed, err := producer.ParseLiveFeed(pc.LiveFeed)
	if err != nil {
		return cfg, fmt.Errorf("producer.live_feed: %w", err)
	}
	cfg.Upload.LiveFeed = feed
	if catalogMode == "cp" {
		if len(pc.Sources) != 0 || pc.Demo != 0 {
			return cfg, errors.New("CP catalog and local/demo sources cannot be combined implicitly")
		}
		assignment, poll := pc.Catalog.Assignment, pc.Catalog.PollInterval
		cfg.SourceProviderFactory = func(ctx context.Context, session producer.SourceSession) (catalog.Provider, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return catalogcp.New(session.Conn, catalogcp.Options{ProducerID: session.ProducerID, TenantID: session.TenantID, SetID: session.SetID, AssignmentID: assignment, PollInterval: poll})
		}
	}
	switch strings.ToLower(pc.Mode) {
	case "buffered":
		cfg.Mode = api.UploadMode_UPLOAD_MODE_BUFFERED
	case "live", "":
		cfg.Mode = api.UploadMode_UPLOAD_MODE_LIVE
	default:
		return cfg, errors.New("producer.mode: live or buffered")
	}
	if pc.Uplink != "" {
		v, err := producer.ParseBitrate(pc.Uplink)
		if err != nil {
			return cfg, err
		}
		cfg.Uplink = v
	}
	if pc.Buffer != "" {
		v, err := storage.ParseCapacity(pc.Buffer)
		if err != nil {
			return cfg, err
		}
		cfg.Buffer = v
	}
	// A producer with nothing attached: the sources are made here (§38.1).
	if pc.Demo > 0 {
		cfg.Sources = append(cfg.Sources, producer.DemoSources(pc.Demo)...)
	}
	// In development the control plane is the one `--dev` describes, so a
	// producer started beside it needs no address of its own.
	if cfg.Cp == "" && c.IsDev() {
		cfg.Cp = c.Client.Addr
	}
	for _, sc := range pc.Sources {
		src := producer.SourceConfig{
			Alias: sc.Alias, Name: sc.Name, Input: sc.Input, Kind: sc.Kind, ContentType: sc.ContentType, Format: sc.Format, Size: sc.Size, Fps: sc.Fps,
			Capture: sc.Capture, Encoder: sc.Encoder, KeyframeInterval: sc.KeyframeInterval, EncoderOptions: sc.EncoderOptions,
			ExtraInputArgs: sc.ExtraInputArgs, ExtraOutputArgs: sc.ExtraOutputArgs, Command: sc.Command, Zone: sc.Zone,
			Controls:        sc.Controls,
			InputCredential: sc.InputCredential, Scope: sc.Scope, Labels: sc.Labels,
		}
		if sc.Onvif != nil {
			src.Onvif = &producer.OnvifConfig{Endpoint: sc.Onvif.Endpoint, ProfileToken: sc.Onvif.ProfileToken, CredentialRef: sc.Onvif.CredentialRef}
		}
		if sc.Idle != nil {
			src.Idle = &producer.IdleConfig{DarkAfter: sc.Idle.DarkAfter, Threshold: sc.Idle.Threshold}
		}
		if strings.EqualFold(sc.MaxBitrate, "onvif") {
			src.MaxBitrateOnvif = true
		} else if sc.MaxBitrate == "" || strings.EqualFold(sc.MaxBitrate, "auto") {
			src.MaxBitrateAuto = true
		} else {
			v, err := producer.ParseBitrate(sc.MaxBitrate)
			if err != nil {
				return cfg, err
			}
			src.MaxBitrate = v
		}
		if sc.Audio != nil {
			a := &producer.AudioConfig{Device: sc.Audio.Device, Codec: sc.Audio.Codec}
			if sc.Audio.Bitrate != "" {
				v, err := producer.ParseBitrate(sc.Audio.Bitrate)
				if err != nil {
					return cfg, err
				}
				a.Bitrate = v
			}
			src.Audio = a
		}
		cfg.Sources = append(cfg.Sources, src)
	}
	for i := range cfg.Sources {
		cfg.Sources[i].Fragment = pc.FragmentDuration
	}

	return cfg, nil
}

// serveReader is `shale serve reader` (§33.4): the reader's credential,
// kept current in its state directory.
func serveReader(ctx context.Context, c *cmd.Config) error {
	ctx, done, err := Telemetry(ctx, c)
	if err != nil {
		return err
	}
	defer done()
	cfg, err := ReaderConfig(c)
	if err != nil {
		return err
	}
	r, err := reader.New(cfg)
	if err != nil {
		return err
	}

	return r.Run(ctx)
}

// ReaderConfig maps the file onto the reader agent's settings.
func ReaderConfig(c *cmd.Config) (reader.Config, error) {
	rc := c.Reader
	if rc.Addr != "" {
		return reader.Config{}, errors.New("reader.addr: the localhost listener for a media server is not built (§33.4); leave it empty, and read with the reader's certificate files")
	}
	cfg := reader.Config{
		StateDir:          c.StateDir("reader"),
		Cp:                c.Cp,
		CaHash:            c.CaHash,
		Tenant:            c.Tenant,
		Dev:               c.IsDev(),
		HeartbeatInterval: rc.HeartbeatInterval,
		Log:               slog.Default(),
	}
	// In development the control plane is the one `--dev` describes.
	if cfg.Cp == "" && c.IsDev() {
		cfg.Cp = c.Client.Addr
	}
	if cfg.Cp == "" {
		return cfg, errors.New("a reader needs cp: the tenant API's gRPC address (server.addr) to join (§33.4)")
	}
	switch rc.CpCa {
	case "":
	case "system":
		pool, err := pki.SystemRoots()
		if err != nil || pool == nil {
			return cfg, fmt.Errorf("reader.cp_ca: the system's roots: %w", err)
		}
		cfg.CpRoots = pool
	default:
		b, err := os.ReadFile(rc.CpCa)
		if err != nil {
			return cfg, fmt.Errorf("reader.cp_ca: %w", err)
		}
		pool, err := pki.Pool(b)
		if err != nil {
			return cfg, fmt.Errorf("reader.cp_ca: %w", err)
		}
		cfg.CpRoots = pool
	}

	return cfg, nil
}

// The relay, apart and in the process of `serve all`.
var (
	serveRelay = func(ctx context.Context, c *cmd.Config) error {
		ctx, done, err := Telemetry(ctx, c)
		if err != nil {
			return err
		}
		defer done()
		if c.Cp == "" {
			return errors.New("a relay needs cp: the cluster API to join (§33.4)")
		}
		r, err := relay.New(relayConfig(c))
		if err != nil {
			return err
		}

		return r.Run(ctx)
	}
	relayInProcess = func(ctx context.Context, c *cmd.Config, clusterAddr string) error {
		rc := relayConfig(c)
		if rc.Cp == "" {
			rc.Cp = inProcessCp(c, clusterAddr)
		}
		r, err := relay.New(rc)
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(200 * time.Millisecond):
		}

		return r.Run(ctx)
	}
)

// serveSatellite is `shale serve satellite` (§41).
func serveSatellite(ctx context.Context, c *cmd.Config) error {
	ctx, done, err := Telemetry(ctx, c)
	if err != nil {
		return err
	}
	defer done()
	cfg, err := SatelliteConfig(c)
	if err != nil {
		return err
	}
	s, err := satellite.New(cfg)
	if err != nil {
		return err
	}

	return s.Run(ctx)
}

// SatelliteConfig maps the file onto the settings of `serve satellite`
// (§36.1).
func SatelliteConfig(c *cmd.Config) (satellite.Config, error) {
	cfg, err := satelliteConfig(c)
	if err != nil {
		return cfg, err
	}
	if c.IsDev() {
		if cfg.Addr == "" {
			cfg.Addr = "127.0.0.1:7460"
		}
		// In development the cluster API is the one `--dev` describes.
		if cfg.Cp == "" {
			cfg.Cp = c.Client.ClusterAddr
		}
	}
	if cfg.Cp == "" {
		return cfg, errors.New("a satellite needs cp: the cluster API to join (§33.4)")
	}

	return cfg, nil
}

// inProcessSatelliteConfig is the satellite of `serve all` (§41.10),
// whose cluster listener is clusterAddr; ok is false under
// `satellite.in_process: false`. The settings are those of `serve
// satellite`, but that it joins as the relay of the process does, on
// loopback, and that development mode has it listen on a port of loopback
// the system picks: nothing dials it at an address of its own, since the
// CP hands it to the producers it assigns, and many `serve all --dev` run
// on one machine at once. Outside development mode it listens on
// `satellite.addr`, `:7460` by default, and producers on other machines
// are handed its routable address as they are the node's (§34.10).
func inProcessSatelliteConfig(c *cmd.Config, clusterAddr string) (satellite.Config, bool, error) {
	if v := c.Satellite.InProcess; v != nil && !*v {
		return satellite.Config{}, false, nil
	}
	cfg, err := satelliteConfig(c)
	if err != nil {
		return cfg, false, err
	}
	if cfg.Cp == "" {
		cfg.Cp = inProcessCp(c, clusterAddr)
	}
	if cfg.Addr == "" && c.IsDev() {
		cfg.Addr = "127.0.0.1:0"
	}

	return cfg, true, nil
}

// satelliteConfig maps the file onto the satellite's settings, wherever it
// runs.
func satelliteConfig(c *cmd.Config) (satellite.Config, error) {
	sc := c.Satellite
	cfg := satellite.Config{
		StateDir:          c.StateDir("satellite"),
		Cp:                c.Cp,
		CaHash:            c.CaHash,
		Dev:               c.IsDev(),
		Addr:              sc.Addr,
		Advertise:         sc.Advertise,
		HeartbeatInterval: sc.HeartbeatInterval,
		TokenSkew:         sc.TokenSkew,
		Log:               slog.Default(),
	}
	if sc.MemoryBudget != "" {
		v, err := storage.ParseCapacity(sc.MemoryBudget)
		if err != nil || v <= 0 {
			return cfg, fmt.Errorf("satellite.memory_budget: %q is not a size", sc.MemoryBudget)
		}
		cfg.MemoryBudget = v
	}
	if sc.RequestBuffer != "" {
		v, err := storage.ParseCapacity(sc.RequestBuffer)
		if err != nil || v <= 0 || v > 64<<20 {
			return cfg, fmt.Errorf("satellite.request_buffer: %q is not a size up to 64MiB", sc.RequestBuffer)
		}
		cfg.RequestBuffer = int(v)
	}
	cfg.RefuseAccepted = sc.Accept != nil && !*sc.Accept
	if sc.RetainedBudget != "" {
		v, err := storage.ParseCapacity(sc.RetainedBudget)
		if err != nil || v <= 0 {
			return cfg, fmt.Errorf("satellite.retained_budget: %q is not a size", sc.RetainedBudget)
		}
		cfg.RetainedBudget = v
	}
	if sc.RetainedPerProducer != "" {
		v, err := storage.ParseCapacity(sc.RetainedPerProducer)
		if err != nil || v <= 0 {
			return cfg, fmt.Errorf("satellite.retained_per_producer: %q is not a size", sc.RetainedPerProducer)
		}
		cfg.RetainedPerProducer = v
	}

	return cfg, nil
}

// rewindBudget is `relay.rewind_budget` in bytes; 0, the default, when
// nothing or nothing parseable was written.
func rewindBudget(v string) int64 {
	n, err := storage.ParseCapacity(v)
	if err != nil {
		slog.Warn("relay.rewind_budget is not a size; the default applies", "value", v, "err", err.Error())
		return 0
	}

	return n
}

// relayConfig maps the file onto the relay's settings (§36.1).
func relayConfig(c *cmd.Config) relay.Config {
	rc := c.Relay
	cfg := relay.Config{
		StateDir:          c.StateDir("relay"),
		Cp:                c.Cp,
		CaHash:            c.CaHash,
		Dev:               c.IsDev(),
		IngestAddr:        rc.IngestAddr,
		WhepAddr:          rc.WhepAddr,
		Advertise:         rc.Advertise,
		WhepAdvertise:     rc.WhepAdvertise,
		WhepCertFile:      rc.WhepCertFile,
		WhepKeyFile:       rc.WhepKeyFile,
		IdleStop:          rc.IdleStop,
		MaxViewers:        rc.MaxViewers,
		ViewersPerActor:   rc.ViewersPerActor,
		RewindBudget:      rewindBudget(rc.RewindBudget),
		Ice:               rc.Ice,
		Nat1To1:           rc.Nat1To1,
		UdpPortMin:        rc.UdpPortMin,
		UdpPortMax:        rc.UdpPortMax,
		HeartbeatInterval: rc.HeartbeatInterval,
		Log:               slog.Default(),
	}
	if c.IsDev() {
		if cfg.IngestAddr == "" {
			cfg.IngestAddr = "127.0.0.1:7430"
		}
		if cfg.WhepAddr == "" {
			cfg.WhepAddr = "127.0.0.1:7431"
		}
	}

	return cfg
}
