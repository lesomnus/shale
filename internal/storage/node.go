package storage

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/hostagent"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/token"
)

// DomNode is the domain byte of a Node (§35.3).
const DomNode pdid.Domain = 12

// Config is a Storage Node's own settings (§36.1, node scope).
type Config struct {
	StateDir string
	Cp       string
	CaHash   string
	Dev      bool
	// HardwareId overrides the machine's identity, for a second node in
	// one process.
	HardwareId string

	// Addr is the data plane listener; ControlAddr the control API (§35.7).
	Addr        string
	ControlAddr string
	// Advertise overrides the data address reported to the CP; a name
	// here is what clients are handed (§34.10).
	Advertise string
	// CertFile and KeyFile are an external certificate the data plane
	// serves in place of the host certificate, both or neither, read again
	// when they change (§33.5). The control API keeps the host's.
	CertFile string
	KeyFile  string
	// HTTP3 serves the data plane over HTTP/3 as well, on UDP at the data
	// port, with the same certificates, and says so in Alt-Svc (§35.6):
	// `storage.http3`, off unless turned on. Development mode is
	// plaintext, and QUIC never is.
	HTTP3 bool

	Sinks  []SinkConfig
	Limits Limits
	Marks  Watermarks

	HeartbeatInterval time.Duration
	EventReplayWindow time.Duration
	SweepInterval     time.Duration
	// GcInterval is how often a sink under pressure gets a round (§21).
	GcInterval time.Duration
	// AbandonEvery is how often open uploads are looked over for the
	// abandon rule (§12.2, §15). It is not the timeout: an upload is
	// abandoned when it has been idle for its own `abandon_timeout`, and
	// this only says how soon after that the node notices.
	AbandonEvery     time.Duration
	TokenSkew        time.Duration
	GcPage           int
	GcProposalFactor float64
	// Quanta and Caps are the Device Queue's weights and backlog caps (§24).
	Quanta Quanta
	Caps   Caps

	Log *slog.Logger
}

func (c *Config) defaults() {
	if c.Addr == "" {
		c.Addr = ":7410"
	}
	if c.ControlAddr == "" {
		c.ControlAddr = ":7411"
	}
	if c.Limits.MaxUploads == 0 {
		c.Limits = DefaultLimits
	}
	if c.Marks.Low == 0 {
		c.Marks = DefaultWatermarks
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 5 * time.Second
	}
	if c.EventReplayWindow == 0 {
		c.EventReplayWindow = 10 * time.Minute
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = 24 * time.Hour
	}
	if c.TokenSkew == 0 {
		c.TokenSkew = time.Minute
	}
	if c.GcPage == 0 {
		c.GcPage = 5000
	}
	if c.GcProposalFactor == 0 {
		c.GcProposalFactor = 3
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	if c.GcInterval == 0 {
		c.GcInterval = time.Minute
	}
	if c.AbandonEvery == 0 {
		c.AbandonEvery = 30 * time.Second
	}
}

// Node is one Storage Node process.
type Node struct {
	cfg   Config
	log   *slog.Logger
	agent *hostagent.Agent
	// id is the row, which joining again may change (admit).
	idMu sync.RWMutex
	id   pdid.Id

	sinks []*Sink
	byId  map[pdid.Id]*Sink

	verifier *token.Verifier
	keys     *hostagent.KeyRing
	m        *metrics
	// queues is one Device Queue per device, shared by its sinks (§24).
	queues map[string]*Queue
	// For the heartbeat's rates (§31): what was committed and what the
	// NICs carried since the last one.
	committedBytes atomic.Int64
	lastCommitted  int64
	lastNet        map[string][2]int64
	lastAt         time.Time
	outbox         *Outbox
	dp             *DataPlane
	// dataCert is the external certificate of the data plane, nil when it
	// serves the host's.
	dataCert *pki.KeyPairFile

	connMu sync.Mutex
	conn   *grpc.ClientConn

	// Ready is closed once the node serves.
	Ready chan struct{}
	// heard says the CP answered a heartbeat of this run: what /readyz says.
	heard atomic.Bool
	// requests are the data plane's requests being answered, which a stop
	// waits for (serveData).
	requests atomic.Int64
	// DataAddr is where the data plane listens, once it does.
	DataAddr string
}

// New prepares a node; Run does the work.
func New(cfg Config) (*Node, error) {
	cfg.defaults()
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return nil, errors.New("storage.cert_file and storage.key_file go together: set both, or neither")
	}
	n := &Node{cfg: cfg, log: cfg.Log, byId: map[pdid.Id]*Sink{}, keys: hostagent.NewKeyRing(cfg.StateDir), Ready: make(chan struct{})}
	if cfg.CertFile != "" {
		if cfg.Dev {
			// The CP hands out http:// in development mode (§34.7), so a
			// certificate here would only break the URLs.
			cfg.Log.Warn("development mode is plaintext: storage.cert_file is not served")
		} else {
			k, err := pki.LoadKeyPairFile(cfg.CertFile, cfg.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("storage.cert_file: %w", err)
			}
			k.Log = cfg.Log
			n.dataCert = k
		}
	}
	n.verifier = n.keys.Verifier
	n.verifier.Skew = cfg.TokenSkew
	n.m = newMetrics(context.Background())
	n.outbox = NewOutbox()
	n.dp = newDataPlane(n, cfg.Limits)
	n.agent = &hostagent.Agent{Kind: DomNode, Store: pki.Store{Dir: cfg.StateDir}, Cp: cfg.Cp, CaHash: cfg.CaHash, Dev: cfg.Dev, HardwareId: cfg.HardwareId, Log: cfg.Log}

	return n, nil
}

// Id is the node's row, Nil until adopted.
func (n *Node) Id() pdid.Id {
	n.idMu.RLock()
	defer n.idMu.RUnlock()

	return n.id
}

// Verifier is the node's view of the key set.
func (n *Node) Verifier() *token.Verifier { return n.verifier }

func (n *Node) sinkOf(id pdid.Id) *Sink { return n.byId[id] }

// Sinks are the sinks this node opened, whether or not the CP let it serve
// them (§28.3): a sink another live node holds is opened and reported, and
// answers nothing until the CP says it is this node's.
func (n *Node) Sinks() []*Sink { return n.sinks }

// PartBuffers is what the uploads hold of the part buffer pool now, the
// most they ever held at once, and the pool's size (§12.2).
func (n *Node) PartBuffers() (used, peak, budget int64) {
	p := n.dp.pool
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.used, p.peak, p.budget
}

// Run opens the sinks, joins, and serves until the context is done.
func (n *Node) Run(ctx context.Context) error {
	if err := os.MkdirAll(n.cfg.StateDir, 0o700); err != nil {
		return err
	}
	n.m = newMetrics(ctx)
	// The identity first: whether the node ran before says what a path with no
	// sink on it is.
	if err := n.agent.Init(); err != nil {
		return err
	}
	defer func() {
		for _, s := range n.sinks {
			s.Close()
		}
	}()
	if err := n.openSinks(); err != nil {
		return err
	}
	if len(n.sinks) == 0 {
		return errors.New("no sinks configured")
	}
	// Sinks that share a device, datasets of one ZFS pool for instance
	// (§22.2): placement spreads across devices, so these give no spread;
	// the heartbeat says so.
	byDevice := map[string][]*Sink{}
	for _, s := range n.sinks {
		byDevice[s.DeviceId] = append(byDevice[s.DeviceId], s)
	}
	for dev, group := range byDevice {
		if len(group) < 2 || dev == "" {
			continue
		}
		var paths []string
		for _, s := range group {
			paths = append(paths, s.Path)
		}
		for _, s := range group {
			s.Warn(fmt.Sprintf("shares device %s with %d other sink(s): no spread across them", dev, len(group)-1))
		}
		n.log.Warn("sinks on one device: placement spreads across devices, not these", "device", dev, "sinks", strings.Join(paths, ", "))
	}
	// Several sinks on one device: warned about in the heartbeat (§22.2).
	byDev := map[string]int{}
	for _, s := range n.sinks {
		byDev[s.DeviceId]++
	}
	for _, s := range n.sinks {
		if byDev[s.DeviceId] > 1 && !n.cfg.Dev {
			s.Warn("several sinks share device " + s.DeviceId)
		}
	}

	if err := agreeOnWorkers(n.sinks); err != nil {
		return err
	}
	n.keys.Load()

	// One Device Queue per device (§24), with the workers its sinks
	// declare, then the startup scan as MAINT work on it; the node serves
	// during the scan (§29).
	g, ctx := errgroup.WithContext(ctx)
	// The queues stop last: the requests in hand when the node is told to
	// stop still need the device, to send the rest of a lamina or to commit
	// the one they wrote. serving is what they wait for.
	qctx, stopQueues := context.WithCancel(context.WithoutCancel(ctx))
	defer stopQueues()
	var serving sync.WaitGroup
	n.queues = map[string]*Queue{}
	for _, s := range n.sinks {
		if _, ok := n.queues[s.DeviceId]; !ok {
			q := NewQueue(n.cfg.Quanta, n.cfg.Caps)
			q.Workers = s.DeviceWorkers
			device := s.DeviceId
			q.Observe = func(c Class, wait time.Duration) {
				n.m.queueWait.Record(context.Background(), float64(wait.Microseconds())/1000, classAttr(device, c))
			}
			n.queues[s.DeviceId] = q
			g.Go(func() error { q.Run(qctx); return nil })
		}
	}
	for _, s := range n.sinks {
		s := s
		g.Go(func() error { n.scan(ctx, s); return nil })
	}

	// The listeners first, so the join reports the ports actually bound.
	dl, err := net.Listen("tcp", n.cfg.Addr)
	if err != nil {
		return err
	}
	n.DataAddr = dl.Addr().String()
	cl, err := net.Listen("tcp", n.cfg.ControlAddr)
	if err != nil {
		return err
	}
	n.cfg.ControlAddr = cl.Addr().String()

	// Join unless the certificate says who we are (§33.4).
	if n.agent.MustJoin() {
		if err := n.admit(ctx); err != nil {
			return err
		}
	} else {
		n.id = n.agent.Id()
		n.log.Info("node", "id", n.id.String())
	}

	tlsCfg, ctlTls, err := n.tlsConfigs()
	if err != nil {
		return err
	}

	h3on := n.serveData(ctx, g, &serving, dl, tlsCfg)

	gs := n.controlServer(ctlTls)
	g.Go(func() error { return gs.Serve(cl) })
	serving.Add(1)
	g.Go(func() error {
		defer serving.Done()
		<-ctx.Done()
		// A stream the CP does not end is not waited for longer than the
		// data plane's requests are.
		t := time.AfterFunc(drainTimeout, gs.Stop)
		defer t.Stop()
		gs.GracefulStop()

		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		serving.Wait()
		stopQueues()

		return nil
	})

	n.log.Info("serving", "data", dl.Addr().String(), "control", cl.Addr().String(), "tls", tlsCfg != nil, "http3", h3on, "cert_file", n.cfg.CertFile)
	close(n.Ready)

	g.Go(func() error { return n.heartbeats(ctx) })
	g.Go(func() error { return n.outbox.Drain(ctx, n.pushEvents, n.log) })
	g.Go(func() error { return n.keyPoll(ctx) })
	g.Go(func() error { return n.sweeps(ctx) })
	g.Go(func() error { return n.gcLoop(ctx) })

	return g.Wait()
}

// httpNoise is where net/http's own log goes: a TCP probe that connects
// and hangs up is a "TLS handshake error ... EOF" every few seconds, which
// is not news; the rest is a warning.
type httpNoise struct{ log *slog.Logger }

func (w httpNoise) Write(p []byte) (int, error) {
	s := strings.TrimSpace(string(p))
	if strings.Contains(s, "TLS handshake error") && strings.HasSuffix(s, "EOF") {
		return len(p), nil
	}
	w.log.Warn("http", "msg", s)

	return len(p), nil
}

// tlsConfigs are the listeners' TLS. Both verify a client certificate
// against the shale CA, the control API requiring one (§33.5). The control
// API serves the host certificate, which the CP verifies against the shale
// CA by the node's identity, whatever address it dials (§35.7). The data
// plane serves the external certificate when one is configured, to a client
// that asks for a name it carries (a browser, for Playback and Export,
// §40.5), and the host certificate to any other: a client that dials an IP
// sends no name. Nil, nil is plaintext, development only.
func (n *Node) tlsConfigs() (data, control *tls.Config, err error) {
	if n.cfg.Dev {
		// Development mode is plaintext everywhere (§33.5).
		return nil, nil, nil
	}
	cert, err := n.agent.Certificate()
	if err != nil {
		return nil, nil, err
	}
	if cert == nil {
		return nil, nil, errors.New("no host certificate")
	}
	bundle, err := n.agent.Store.Bundle()
	if err != nil {
		return nil, nil, err
	}
	host := func() *tls.Certificate {
		// Re-read so a renewed certificate is served without a restart.
		c, err := n.agent.Certificate()
		if err != nil || c == nil {
			return cert
		}

		return c
	}
	control = &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return host(), nil
		},
	}
	if len(bundle) > 0 {
		pool, err := pki.Pool(bundle)
		if err != nil {
			return nil, nil, err
		}
		control.ClientCAs = pool
		control.ClientAuth = tls.VerifyClientCertIfGiven
	}
	if n.dataCert == nil {
		return control, control, nil
	}

	data = control.Clone()
	data.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		if c := n.dataCert.Certificate(); c != nil && carries(c, hello.ServerName) {
			return c, nil
		}

		return host(), nil
	}

	return data, control, nil
}

// trustCurrent has cfg, a listener's finished configuration, verify client
// certificates against the bundle as it is at each handshake: a renewal
// that brought the next CA of a rollover (§33.5) has the node trust a
// producer, and the CP, renewed from it without a restart.
func (n *Node) trustCurrent(cfg *tls.Config) *tls.Config {
	if cfg.ClientCAs == nil {
		return cfg
	}
	base := cfg.Clone()
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		pool, err := n.agent.TrustPool()
		if err != nil || pool == nil {
			return nil, nil
		}
		c := base.Clone()
		c.ClientCAs = pool

		return c, nil
	}

	return cfg
}

// carries says whether the certificate is good for the name a client asked
// for; an empty name, from a client that dialed an IP, is none.
func carries(c *tls.Certificate, name string) bool {
	if name == "" {
		return false
	}
	leaf := c.Leaf
	if leaf == nil && len(c.Certificate) > 0 {
		leaf, _ = x509.ParseCertificate(c.Certificate[0])
	}

	return leaf != nil && leaf.VerifyHostname(name) == nil
}

// controlServer is the NodeControl gRPC service: over mTLS it accepts one
// peer, the Control Plane (§35.7).
func (n *Node) controlServer(tlsCfg *tls.Config) *grpc.Server {
	opts := hostagent.KeepaliveServer()
	if tlsCfg != nil {
		c := tlsCfg.Clone()
		c.ClientAuth = tls.RequireAndVerifyClientCert
		c.NextProtos = []string{"h2"}
		opts = append(opts, grpc.Creds(credentials.NewTLS(n.trustCurrent(c))))
		opts = append(opts, grpc.ChainUnaryInterceptor(cpOnlyUnary), grpc.ChainStreamInterceptor(cpOnlyStream))
	}
	gs := grpc.NewServer(opts...)
	api.RegisterNodeControlServer(gs, &control{n: n})

	return gs
}

func cpOnly(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "no peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || len(info.State.VerifiedChains[0]) == 0 {
		return status.Error(codes.Unauthenticated, "no client certificate")
	}
	if !pki.IsCp(info.State.VerifiedChains[0][0]) {
		return status.Error(codes.PermissionDenied, "the control API serves the control plane only")
	}

	return nil
}

func cpOnlyUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	if err := cpOnly(ctx); err != nil {
		return nil, err
	}

	return h(ctx, req)
}

func cpOnlyStream(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	if err := cpOnly(ss.Context()); err != nil {
		return err
	}

	return h(srv, ss)
}

// ---- the CP connection --------------------------------------------------

func (n *Node) client(ctx context.Context) (*grpc.ClientConn, error) {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	if n.conn != nil {
		return n.conn, nil
	}
	c, err := n.agent.Dial(ctx)
	if err != nil {
		return nil, err
	}
	n.conn = c

	return c, nil
}

func (n *Node) resetClient() {
	n.connMu.Lock()
	defer n.connMu.Unlock()
	if n.conn != nil {
		n.conn.Close()
		n.conn = nil
	}
}

func (n *Node) dataAddress() string {
	if n.cfg.Advertise != "" {
		return n.cfg.Advertise
	}
	if n.DataAddr != "" {
		return n.DataAddr
	}

	return n.cfg.Addr
}

func (n *Node) sinkReports() []*api.SinkReport {
	var vs []*api.SinkReport
	for _, s := range n.sinks {
		// One whose disk is not there is not reported, as one pulled is not:
		// it is pending adoption until it is back (§28.3).
		if s.Present() == nil {
			vs = append(vs, s.Report())
		}
	}

	return vs
}

// warnings are the node's own: the sinks it does not report, and why.
func (n *Node) warnings() []string {
	var vs []string
	for _, s := range n.sinks {
		if err := s.Present(); err != nil {
			vs = append(vs, fmt.Sprintf("sink %s: %s", s.Id, err))
		}
	}

	return vs
}

func (n *Node) deviceReports() []*api.DeviceReport {
	seen := map[string]bool{}
	var vs []*api.DeviceReport
	for _, s := range n.sinks {
		if seen[s.DeviceId] || s.Present() != nil {
			continue
		}
		seen[s.DeviceId] = true
		capacity, _, _ := s.Statfs()
		if s.Capacity > 0 {
			capacity = s.Capacity
		}
		dr := api.DeviceReport_builder{HardwareId: s.DeviceId, Capacity: capacity}
		for _, o := range n.sinks {
			if o.DeviceId == s.DeviceId {
				dr.IoErrors += o.ioErrors.Load()
				dr.FailedWrites += o.failedWrites.Load()
			}
		}
		if q := n.queues[s.DeviceId]; q != nil {
			dr.QueueWrite, dr.QueueRead, dr.QueueMaint = int32(q.Depth(ClassWrite)), int32(q.Depth(ClassRead)), int32(q.Depth(ClassMaint))
		}
		vs = append(vs, dr.Build())
	}

	return vs
}

// agreeOnWorkers refuses sinks that share a device but declare different
// device_workers: the workers are the device's, not a sink's (§24).
func agreeOnWorkers(sinks []*Sink) error {
	first := map[string]*Sink{}
	for _, s := range sinks {
		if o, ok := first[s.DeviceId]; ok && o.DeviceWorkers != s.DeviceWorkers {
			return fmt.Errorf("sinks %s and %s share device %s but declare device_workers %d and %d", o.Path, s.Path, s.DeviceId, o.DeviceWorkers, s.DeviceWorkers)
		} else if !ok {
			first[s.DeviceId] = s
		}
	}

	return nil
}

// queue is the Device Queue of a sink's device; before Run, or for a sink
// of no known device, the job runs at once.
func (n *Node) queue(s *Sink) *Queue {
	if q := n.queues[s.DeviceId]; q != nil {
		return q
	}

	return nil
}

// onDevice runs fn as a job of the class on the sink's device (§24), or
// inline when the node has no queue for it yet.
func (n *Node) onDevice(ctx context.Context, s *Sink, class Class, cost int64, fn func() error) error {
	q := n.queue(s)
	if q == nil {
		return fn()
	}

	return q.Submit(ctx, class, cost, fn)
}

func (n *Node) joinCall(ctx context.Context, conn *grpc.ClientConn, hj *api.HostJoin) (hostagent.Answer, error) {
	resp, err := api.NewNodeServiceClient(conn).Join(ctx, api.NodeJoinRequest_builder{
		Host:           hj,
		Interfaces:     hostagent.Interfaces(),
		Sinks:          n.sinkReports(),
		Devices:        n.deviceReports(),
		ControlAddress: n.cfg.ControlAddr,
		DataAddress:    n.dataAddress(),
	}.Build())
	if err != nil {
		return hostagent.Answer{}, err
	}

	return hostagent.Answer{JoinAnswer: resp.GetAnswer(), Keys: resp.GetKeys()}, nil
}

// heartbeats reports every heartbeat_interval and applies what the CP
// answers about the sinks (§27, §28.3).
// admit joins until the node holds a certificate the CP takes (§33.4),
// and goes on as whoever that certificate names: the row it had, or a new
// one once an operator erased that or the CP lost it. Meanwhile it
// serves: tokens signed for the row it had are good until they end.
func (n *Node) admit(ctx context.Context) error {
	ans, err := n.agent.Admit(ctx, n.joinCall)
	if err != nil {
		return err
	}
	n.keys.Apply(ans.Keys)
	id := n.agent.Id()
	n.idMu.Lock()
	n.id = id
	n.idMu.Unlock()
	n.resetClient()
	n.log.Info("node", "id", id.String())

	return nil
}

func (n *Node) heartbeats(ctx context.Context) error {
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		if n.agent.MustJoin() {
			if err := n.admit(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				n.log.Warn("join", "err", err.Error())
			}
		}
		err := n.heartbeat(ctx)
		n.agent.Answered(err)
		if err != nil {
			n.log.Warn("heartbeat", "err", err.Error())
			n.resetClient()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (n *Node) heartbeat(ctx context.Context) error {
	conn, err := n.client(ctx)
	if err != nil {
		return err
	}
	leaf, _ := n.agent.Leaf()
	serial := ""
	if leaf != nil {
		serial = pki.Serial(leaf)
	}
	var uploads int64
	var laminae int64
	// What the CP is about to hear of, and its answer therefore covers.
	excluded := map[*Sink]int64{}
	for _, s := range n.sinks {
		excluded[s] = s.excluded.Load()
		if s.Recheck() != nil {
			continue
		}
		uploads += s.uploads.Load()
		laminae += int64(s.Index.Len())
		rep := s.Report()
		n.m.free.Record(ctx, rep.GetFree(), sinkAttr(s))
		n.m.pressure.Record(ctx, int64(rep.GetPressure()), sinkAttr(s))
		n.m.indexed.Record(ctx, int64(s.Index.Len()), sinkAttr(s))
		scanned := int64(0)
		if s.Index.Scanned() {
			scanned = 1
		}
		n.m.scanDone.Record(ctx, scanned, sinkAttr(s))
	}
	n.rates(ctx)
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	resp, err := api.NewNodeServiceClient(conn).Heartbeat(cctx, api.NodeHeartbeatRequest_builder{
		CertSerial:      serial,
		CaHash:          n.agent.BundleHash(),
		KeyIds:          n.verifier.Kids(),
		Devices:         n.deviceReports(),
		Sinks:           n.sinkReports(),
		Interfaces:      hostagent.Interfaces(),
		ControlAddress:  n.cfg.ControlAddr,
		DataAddress:     n.dataAddress(),
		Version:         hostagent.Version,
		UploadsInFlight: uploads,
		IndexLaminae:    laminae,
		Warnings:        n.warnings(),
	}.Build())
	if err != nil {
		return err
	}
	for _, a := range resp.GetSinks() {
		id, err := pdid.From(a.GetSinkId())
		if err != nil {
			continue
		}
		if s := n.byId[id]; s != nil {
			if s.Serves() != a.GetServe() {
				n.log.Info("sink attachment", "sink", id.String(), "serve", a.GetServe(), "attachment", a.GetAttachment().String())
			}
			s.SetServe(a.GetServe())
			s.SetAccept(a.GetAcceptWrites())
		}
	}
	for s, at := range excluded {
		// The CP knows of the errors: whether the device takes writes is its
		// to say from here (§27).
		s.excluded.CompareAndSwap(at, 0)
	}
	// The CP knows the node is back and where, and the node which sinks are
	// its to serve.
	n.heard.Store(true)
	if resp.GetRenewCertificate() || n.agent.NeedsRenewal(time.Now()) {
		if err := n.agent.Renew(ctx, conn, func(ctx context.Context, conn *grpc.ClientConn, csr []byte) ([]byte, []byte, error) {
			r, err := api.NewNodeServiceClient(conn).RenewCertificate(ctx, api.NodeRenewCertificateRequest_builder{Csr: csr}.Build())
			if err != nil {
				return nil, nil, err
			}

			return r.GetCertificate(), r.GetCaBundle(), nil
		}); err != nil {
			n.log.Warn("renew certificate", "err", err.Error())
		} else {
			n.log.Info("certificate renewed")
			n.resetClient()
		}
	}

	return nil
}

func (n *Node) pushEvents(ctx context.Context, evs []*api.Event) error {
	conn, err := n.client(ctx)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := api.NewNodeServiceClient(conn).PushEvents(cctx, api.NodePushEventsRequest_builder{Events: evs}.Build())
	if err != nil {
		n.resetClient()
		return err
	}
	if int(resp.GetApplied()) < len(evs) {
		n.log.Warn("events refused", "sent", len(evs), "applied", resp.GetApplied())
	}

	return nil
}

// ---- the key set ---------------------------------------------------------

// keyPoll keeps the key set current (§33.3).
func (n *Node) keyPoll(ctx context.Context) error {
	return n.keys.Poll(ctx, n.client, func(err error) {
		if !n.agent.Joining() {
			n.log.Warn("keys", "err", err.Error())
		}
	})
}

// ---- scans and sweeps ----------------------------------------------------

// scanIncomplete is the sink's warning while its scan could not read it all.
const scanIncomplete = "the startup scan could not read the whole sink; it is not reconciled, and has no GC, until one does"

// scanRetry is how long after a scan that failed the next one starts, at first
// and at most.
var scanRetry = [2]time.Duration{time.Minute, time.Hour}

// scan scans the sink at startup, again until a scan has seen all of it.
func (n *Node) scan(ctx context.Context, s *Sink) {
	for wait := scanRetry[0]; ; wait = min(2*wait, scanRetry[1]) {
		err := n.scanOnce(ctx, s)
		if err == nil {
			s.Unwarn(scanIncomplete)
			return
		}
		if ctx.Err() != nil {
			return
		}
		s.Warn(scanIncomplete)
		n.log.Warn("scan", "sink", s.Id.String(), "err", err.Error(), "retry_in", wait.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (n *Node) scanOnce(ctx context.Context, s *Sink) error {
	start := time.Now()
	// What the last run wrote may be in memory alone, if only the process
	// ended: a file the scan calls complete is to be one that stays (§12.4).
	if err := s.Sync(); err != nil {
		n.failed(s, opWrite, err)
		return fmt.Errorf("syncfs: %w", err)
	}
	res, err := s.Index.Scan(ctx, s, func(k int) { n.log.Info("scan", "sink", s.Id.String(), "files", k) }, func() error {
		return n.onDevice(ctx, s, ClassMaint, 256*Align, func() error { return nil })
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, err := range res.Errors {
		n.failed(s, opRead, err)
	}
	if res.Unread > 0 {
		n.log.Warn("scan: not readable, and left alone", "sink", s.Id.String(), "n", res.Unread, "first", res.Errors[0].Error())
	}
	if errors.Is(err, errSinkGone) {
		return err
	}
	if err == nil {
		n.log.Info("scan done", "sink", s.Id.String(), "complete", res.Complete, "open", len(res.Open), "damaged", len(res.Damaged), "took", time.Since(start).String())
	}

	// Open uploads follow the abandon rule from their own record (§12.2).
	n.dp.adoptOpen(s, res.Open)
	n.replay(s, s.Index.Snapshot())
	// Last, since these may wait for a request that has the key.
	n.dp.removeEmpty(ctx, s, res.Empty)
	n.dp.removeDamaged(ctx, s, res.Damaged)

	return err
}

// replay queues the commits whose events a crash may have lost (§12.4). An
// entry is in the index while its event is queued: a deletion takes it out
// before queueing its own, so none is reported stored after it was deleted.
func (n *Node) replay(s *Sink, entries []*Entry) {
	cutoff := time.Now().Add(-n.cfg.EventReplayWindow)
	for _, e := range entries {
		if !e.Committed.After(cutoff) {
			continue
		}
		s.Index.with(e.Key, func(e *Entry) {
			n.outbox.Push(api.Event_builder{Stored: storedEvent(s, e, e.Committed)}.Build())
		})
	}
}

func (n *Node) sweeps(ctx context.Context) error {
	t := time.NewTicker(n.cfg.AbandonEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		n.dp.sweepAbandoned(ctx)
	}
}

// Outbox is the in-RAM queue of events waiting for the CP (§34.9).
type Outbox struct {
	mu   sync.Mutex
	q    []*api.Event
	wake chan struct{}
}

func NewOutbox() *Outbox {
	return &Outbox{wake: make(chan struct{}, 1)}
}

// Push queues an event.
func (o *Outbox) Push(ev *api.Event) {
	o.mu.Lock()
	o.q = append(o.q, ev)
	o.mu.Unlock()
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// Len is how many events wait.
func (o *Outbox) Len() int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return len(o.q)
}

// Drain sends batches with backoff until the context is done.
func (o *Outbox) Drain(ctx context.Context, push func(ctx context.Context, evs []*api.Event) error, log *slog.Logger) error {
	backoff := time.Second
	for {
		o.mu.Lock()
		batch := o.q
		if len(batch) > 500 {
			batch = batch[:500]
		}
		o.mu.Unlock()

		if len(batch) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-o.wake:
			}
			continue
		}

		if err := push(ctx, batch); err != nil {
			log.Warn("push events", "n", len(batch), "err", err.Error(), "retry_in", backoff.String())
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second

		o.mu.Lock()
		o.q = o.q[len(batch):]
		o.mu.Unlock()
	}
}

// ---- the control API -----------------------------------------------------

type control struct {
	api.UnimplementedNodeControlServer
	n *Node
}

func (c *control) sink(id []byte) (*Sink, error) {
	sid, err := pdid.From(id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "sink_id")
	}
	s := c.n.byId[sid]
	if s == nil {
		return nil, status.Errorf(codes.NotFound, "sink %s is not on this node", sid)
	}

	return s, nil
}

// Delete unlinks keys now (§20.3, §35.7).
func (c *control) Delete(ctx context.Context, req *api.NodeDeleteRequest) (*api.NodeDeleteResponse, error) {
	s, err := c.sink(req.GetSinkId())
	if err != nil {
		return nil, err
	}
	wctx, cancel := context.WithTimeout(ctx, keyWait)
	defer cancel()
	var out []*api.NodeDeleteResponse_Key
	for _, key := range req.GetKeys() {
		res := c.n.unlink(wctx, s, key)
		out = append(out, api.NodeDeleteResponse_Key_builder{Key: key, Result: res}.Build())
	}

	return api.NodeDeleteResponse_builder{Keys: out}.Build(), nil
}

// keyWait bounds how long one call of the CP's, or one GC decision, waits for
// keys that have a writer. The CP asks again.
const keyWait = 5 * time.Second

// errKeyBusy is a key whose writer did not end within keyWait.
var errKeyBusy = errors.New("the key has a writer")

// withKey calls f with the key's upload held, as whoever changes its file does:
// no request writes the file, commits it or makes another meanwhile.
func (n *Node) withKey(ctx context.Context, s *Sink, key string, f func(u *upload) error) error {
	u := n.dp.enter(s, key, nil)
	defer n.dp.leave(u, nil)
	if !u.mu.TryLock() && !u.mu.LockUnless(ctx.Done()) {
		return errKeyBusy
	}
	defer u.mu.Unlock()

	return f(u)
}

// unlink removes a file and reports it (§21.2). A key that has a writer is let
// be until ctx ends, and then answered FAILED: unlinked under it, the file
// would be committed all the same, and be nowhere.
func (n *Node) unlink(ctx context.Context, s *Sink, key string) api.DeleteResult {
	path, err := s.FilePath(key)
	if err != nil {
		return api.DeleteResult_DELETE_RESULT_FAILED
	}
	res := api.DeleteResult_DELETE_RESULT_FAILED
	if err := n.withKey(ctx, s, key, func(u *upload) error {
		var err error
		res, err = n.unlinkHeld(s, u, path)

		return err
	}); err != nil {
		n.log.Warn("unlink", "key", key, "err", err.Error())
	}

	return res
}

// unlinkHeld is unlink under the key's mu.
func (n *Node) unlinkHeld(s *Sink, u *upload, path string) (api.DeleteResult, error) {
	const failed = api.DeleteResult_DELETE_RESULT_FAILED
	key := u.key
	e, _ := s.Index.Get(key)
	var rec *api.LaminaRecord
	var size int64
	if e != nil {
		rec, size = e.Record, e.Size
	} else if st, err := os.Stat(path); err == nil {
		rec, _ = ReadRecordPath(path)
		size = st.Size()
	}
	if err := s.Present(); err != nil {
		return failed, err
	}
	// The unlink is MAINT work on the device (§21.2, §24).
	err := n.onDevice(context.Background(), s, ClassMaint, Align, func() error { return os.Remove(path) })
	if errors.Is(err, os.ErrNotExist) {
		if err := s.verify(); err != nil {
			return failed, err
		}
		u.untrack()
		s.Index.Remove(key)

		return api.DeleteResult_DELETE_RESULT_ABSENT, nil
	}
	if err != nil {
		n.failed(s, opWrite, err)
		return failed, err
	}
	u.untrack()
	s.Index.Remove(key)
	n.outbox.Push(api.Event_builder{Deleted: api.LaminaDeleted_builder{
		SinkId: s.Id.Bytes(), LaminaKey: key, LaminaId: rec.GetLaminaId(), AttemptId: rec.GetAttemptId(),
		Size: size, DateDeleted: timestamppb.Now(),
	}.Build()}.Build())

	return api.DeleteResult_DELETE_RESULT_DELETED, nil
}

// SetDates rewrites the dates in the xattrs (§20.3).
func (c *control) SetDates(ctx context.Context, req *api.NodeSetDatesRequest) (*api.NodeSetDatesResponse, error) {
	s, err := c.sink(req.GetSinkId())
	if err != nil {
		return nil, err
	}
	if err := s.Present(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	wctx, cancel := context.WithTimeout(ctx, keyWait)
	defer cancel()
	var absent []string
	for _, d := range req.GetDates() {
		err := c.n.setDates(wctx, s, d.GetKey(), d.GetDateExpired(), d.GetDateDeleted())
		if errors.Is(err, errKeyBusy) {
			// Absent would have the CP take the dates for settled.
			return nil, status.Errorf(codes.Unavailable, "%s: %s", d.GetKey(), err)
		}
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				c.n.log.Warn("set dates", "key", d.GetKey(), "err", err.Error())
			}
			absent = append(absent, d.GetKey())
		}
	}

	return api.NodeSetDatesResponse_builder{Absent: absent}.Build(), nil
}

// setDates rewrites one file's dates, with the key held: the record is read,
// changed and written, and a commit in between would be undone by it.
func (n *Node) setDates(ctx context.Context, s *Sink, key string, expired, deleted *timestamppb.Timestamp) error {
	path, err := s.FilePath(key)
	if err != nil {
		return err
	}

	return n.withKey(ctx, s, key, func(u *upload) error {
		rec, err := ReadRecordPath(path)
		if err != nil {
			n.failed(s, opRead, err)
			return err
		}
		n.dp.paused(stepRead, key)
		date := func(rec *api.LaminaRecord) {
			if expired != nil {
				rec.SetDateExpiredMs(expired.AsTime().UnixMilli())
			}
			if deleted != nil {
				rec.SetDateDeletedMs(deleted.AsTime().UnixMilli())
			} else {
				rec.SetDateDeletedMs(0)
			}
		}
		date(rec)
		if err := WriteRecordPath(path, rec); err != nil {
			n.failed(s, opWrite, err)
			return err
		}
		n.dp.paused(stepDated, key)
		if u.record != nil {
			// An open upload commits with the record it has in RAM.
			r := proto.Clone(u.record).(*api.LaminaRecord)
			date(r)
			u.setRecord(r)
		}
		if e, ok := s.Index.Get(key); ok {
			s.Index.Add(EntryOf(key, rec, e.Size, e.Committed))
		}

		return nil
	})
}

func (c *control) SetSinkState(ctx context.Context, req *api.NodeSetSinkStateRequest) (*api.NodeSetSinkStateResponse, error) {
	s, err := c.sink(req.GetSinkId())
	if err != nil {
		return nil, err
	}
	s.SetAccept(req.GetAcceptWrites())
	c.n.log.Info("sink state", "sink", s.Id.String(), "accept_writes", req.GetAcceptWrites())

	return &api.NodeSetSinkStateResponse{}, nil
}

func (c *control) Locate(ctx context.Context, req *api.NodeLocateRequest) (*api.NodeLocateResponse, error) {
	return api.NodeLocateResponse_builder{Supported: false}.Build(), nil
}

func (c *control) Gc(ctx context.Context, req *api.NodeGcRequest) (*api.NodeGcResponse, error) {
	s, err := c.sink(req.GetSinkId())
	if err != nil {
		return nil, err
	}
	if err := s.Present(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	st, err := c.n.gcRound(ctx, s, api.GcReason_GC_REASON_PRESSURE, true)
	if err != nil {
		return nil, err
	}

	return api.NodeGcResponse_builder{Proposed: st.proposed, Deleted: st.deleted, ReclaimedBytes: st.reclaimed}.Build(), nil
}

// Reconcile streams every complete file newer than `since` and says which
// of the DELETING keys are absent (§34.9). Until the startup scan has seen every
// file the node does not know, and says that rather than answer with what it
// has seen: the CP would take the sink for reconciled.
func (c *control) Reconcile(req *api.NodeReconcileRequest, stream grpc.ServerStreamingServer[api.NodeReconcileResponse]) error {
	s, err := c.sink(req.GetSinkId())
	if err != nil {
		return err
	}
	if err := s.Present(); err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	if !s.Index.Scanned() {
		return status.Errorf(codes.Unavailable, "sink %s: the startup scan is not done", s.Id)
	}
	var since time.Time
	if req.GetDateSince() != nil {
		since = req.GetDateSince().AsTime()
	}
	entries := s.Index.Snapshot()
	var total int64
	for _, e := range entries {
		if !e.Committed.After(since) {
			continue
		}
		total++
	}
	if err := stream.Send(api.NodeReconcileResponse_builder{Total: &total}.Build()); err != nil {
		return err
	}
	for _, e := range entries {
		if !e.Committed.After(since) {
			continue
		}
		if err := stream.Send(api.NodeReconcileResponse_builder{Record: storedEvent(s, e, e.Committed)}.Build()); err != nil {
			return err
		}
	}
	for _, key := range req.GetDeleting() {
		path, err := s.FilePath(key)
		if err != nil {
			continue
		}
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			if err := s.verify(); err != nil {
				return status.Error(codes.Unavailable, err.Error())
			}
			k := key
			if err := stream.Send(api.NodeReconcileResponse_builder{Absent: &k}.Build()); err != nil {
				return err
			}
		}
	}

	return nil
}

func (c *control) InstallCertificate(ctx context.Context, req *api.NodeInstallCertificateRequest) (*api.NodeInstallCertificateResponse, error) {
	if err := c.n.agent.Store.SetCert(req.GetCertificate(), req.GetCaBundle()); err != nil {
		return nil, err
	}
	certs, err := pki.ParseCerts(req.GetCertificate())
	if err != nil || len(certs) == 0 {
		return nil, status.Error(codes.InvalidArgument, "certificate")
	}
	c.n.resetClient()

	return api.NodeInstallCertificateResponse_builder{CertSerial: pki.Serial(certs[0])}.Build(), nil
}

// rates are the gauges the heartbeat derives from what happened since the
// last one (§31): the ingest rate, the NICs, the buffer pool, the device
// queues, and the age of the oldest open upload per sink.
func (n *Node) rates(ctx context.Context) {
	now := time.Now()
	if !n.lastAt.IsZero() {
		if dt := now.Sub(n.lastAt).Seconds(); dt > 0 {
			committed := n.committedBytes.Load()
			n.m.ingestBps.Record(ctx, int64(float64(committed-n.lastCommitted)*8/dt))
			n.lastCommitted = committed
			if cur := netDev(); cur != nil && n.lastNet != nil {
				for name, v := range cur {
					prev, ok := n.lastNet[name]
					if !ok {
						continue
					}
					attr := metric.WithAttributes(attribute.String("interface", name))
					n.m.nicRx.Record(ctx, int64(float64(v[0]-prev[0])*8/dt), attr)
					n.m.nicTx.Record(ctx, int64(float64(v[1]-prev[1])*8/dt), attr)
				}
			}
		}
	} else {
		n.lastCommitted = n.committedBytes.Load()
	}
	n.lastNet = netDev()
	n.lastAt = now
	if n.dp != nil {
		n.m.poolUsed.Record(ctx, n.dp.pool.Used())
		for s, age := range n.dp.uploadAges(now) {
			n.m.uploadAge.Record(ctx, age.Milliseconds(), sinkAttr(s))
		}
	}
	for device, q := range n.queues {
		for _, c := range []Class{ClassWrite, ClassRead, ClassMaint} {
			n.m.queueDepth.Record(ctx, int64(q.Depth(c)), classAttr(device, c))
		}
	}
}
