// Package relay is the live path (§39): it takes a producer's TS bytes over
// one gRPC stream and fans the video out to viewers over WebRTC (WHEP). It
// holds no state, reads no lamina, and trusts one thing: a CP signature on
// a token.
package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"

	"github.com/lesomnus/payday/pdid"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/hostagent"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/token"
)

// DomRelay is the domain byte of a Relay (§35.3), DomSatellite a
// Satellite's.
const (
	DomRelay     pdid.Domain = 24
	DomSatellite pdid.Domain = 43
)

// MaxFragment bounds one ingest message, a fragment as the producer sends
// it (§39.3).
const MaxFragment = 32 << 20

// Config is a relay's own settings (§36.1, relay scope).
type Config struct {
	StateDir   string
	Cp         string
	CaHash     string
	Dev        bool
	HardwareId string

	// IngestAddr is the gRPC listener producers dial; WhepAddr the HTTPS
	// listener viewers dial. Advertise overrides the host of the addresses
	// reported.
	IngestAddr string
	WhepAddr   string
	Advertise  string
	// WhepAdvertise is the WHEP address reported instead, a host or
	// host:port: the name a browser-trusted certificate carries (§39.4).
	WhepAdvertise string
	// WhepCertFile and WhepKeyFile are an external certificate the WHEP
	// listener serves in place of the host certificate, both or neither,
	// read again when they change (§33.5). Ingest keeps the host's.
	WhepCertFile string
	WhepKeyFile  string

	IdleStop        time.Duration
	MaxViewers      int
	ViewersPerActor int
	// RewindBudget bounds what the recent windows of every source hold
	// together, in bytes (§39.5).
	RewindBudget int64
	// Ice servers, e.g. "stun:stun.l.google.com:19302".
	Ice []string
	// Nat1To1 are public IPs to announce as host candidates.
	Nat1To1    []string
	UdpPortMin int
	UdpPortMax int

	HeartbeatInterval time.Duration
	TokenSkew         time.Duration
	Log               *slog.Logger
}

// DefaultHeartbeatInterval is how often a relay reports to the CP: a
// third of the CP's `relay_down_after` (§39.2), so a relay is down after
// three heartbeats that did not arrive.
const DefaultHeartbeatInterval = 2 * time.Second

func (c *Config) defaults() {
	if c.IngestAddr == "" {
		c.IngestAddr = ":7430"
	}
	if c.WhepAddr == "" {
		c.WhepAddr = ":7431"
	}
	if c.IdleStop == 0 {
		c.IdleStop = 10 * time.Second
	}
	if c.MaxViewers == 0 {
		c.MaxViewers = 500
	}
	if c.ViewersPerActor == 0 {
		c.ViewersPerActor = 16
	}
	if c.RewindBudget == 0 {
		c.RewindBudget = 1 << 30
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
}

// Relay is one relay process.
type Relay struct {
	cfg   Config
	log   *slog.Logger
	agent *hostagent.Agent
	keys  *hostagent.KeyRing
	// id is the row, which joining again may change (admit).
	idMu sync.RWMutex
	id   pdid.Id

	connMu sync.Mutex
	conn   *grpc.ClientConn

	sources *sources
	whep    *whepServer
	m       *metrics
	// whepCert is the external certificate of the WHEP listener, nil when
	// it serves the host's.
	whepCert *pki.KeyPairFile

	// IngestAddr and WhepAddr are the addresses bound, once Run listens.
	IngestAddr string
	WhepAddr   string
	// Ready is closed once the relay serves.
	Ready chan struct{}
}

// New prepares a relay; Run does the work.
func New(cfg Config) (*Relay, error) {
	cfg.defaults()
	if (cfg.WhepCertFile == "") != (cfg.WhepKeyFile == "") {
		return nil, errors.New("relay.whep_cert_file and relay.whep_key_file go together: set both, or neither")
	}
	r := &Relay{cfg: cfg, log: cfg.Log, keys: hostagent.NewKeyRing(cfg.StateDir), Ready: make(chan struct{})}
	if cfg.WhepCertFile != "" {
		if cfg.Dev {
			// The CP hands out http:// in development mode (§34.7), so a
			// certificate here would only break the URLs.
			cfg.Log.Warn("development mode is plaintext: relay.whep_cert_file is not served")
		} else {
			k, err := pki.LoadKeyPairFile(cfg.WhepCertFile, cfg.WhepKeyFile)
			if err != nil {
				return nil, fmt.Errorf("relay.whep_cert_file: %w", err)
			}
			k.Log = cfg.Log
			r.whepCert = k
		}
	}
	r.keys.Verifier.Skew = cfg.TokenSkew
	r.m = newMetrics(context.Background())
	r.agent = &hostagent.Agent{Kind: DomRelay, Store: pki.Store{Dir: cfg.StateDir}, Cp: cfg.Cp, CaHash: cfg.CaHash, Dev: cfg.Dev, HardwareId: cfg.HardwareId, Log: cfg.Log}
	r.sources = newSources(r)

	return r, nil
}

// Id is the relay's row, Nil until adopted.
func (r *Relay) Id() pdid.Id {
	r.idMu.RLock()
	defer r.idMu.RUnlock()

	return r.id
}

// Verifier checks tokens against the current key set.
func (r *Relay) Verifier() *token.Verifier { return r.keys.Verifier }

// Run joins, then serves ingest and WHEP until the context is done.
func (r *Relay) Run(ctx context.Context) error {
	if err := os.MkdirAll(r.cfg.StateDir, 0o700); err != nil {
		return err
	}
	r.m = newMetrics(ctx)
	if err := r.agent.Init(); err != nil {
		return err
	}
	r.keys.Load()

	// The listeners first, so the join reports the ports actually bound.
	il, err := net.Listen("tcp", r.cfg.IngestAddr)
	if err != nil {
		return err
	}
	r.IngestAddr = il.Addr().String()
	wl, err := net.Listen("tcp", r.cfg.WhepAddr)
	if err != nil {
		return err
	}
	r.WhepAddr = wl.Addr().String()

	if r.agent.MustJoin() {
		if err := r.admit(ctx); err != nil {
			return err
		}
	} else {
		r.id = r.agent.Id()
		r.log.Info("relay", "id", r.id.String())
	}

	tlsCfg, whepTls, err := r.tlsConfigs()
	if err != nil {
		return err
	}

	g, ctx := errgroup.WithContext(ctx)

	// Ingest: producers dial with a publish token; TLS with the host
	// certificate, no client certificate needed (§39.7). A message is one
	// fragment, which a busy 4K camera makes a few megabytes.
	opts := append(hostagent.KeepaliveServer(), grpc.MaxRecvMsgSize(MaxFragment))
	if tlsCfg != nil {
		c := tlsCfg.Clone()
		c.NextProtos = []string{"h2"}
		opts = append(opts, grpc.Creds(credentials.NewTLS(c)))
	}
	gs := grpc.NewServer(opts...)
	api.RegisterRelayIngestServer(gs, &ingest{r: r})
	g.Go(func() error { return gs.Serve(il) })
	g.Go(func() error {
		<-ctx.Done()
		// Graceful for a moment, then not: an attached producer's stream
		// is open for as long as the producer likes, and a relay that
		// waited for it would never stop (§39.6).
		hard := time.AfterFunc(2*time.Second, gs.Stop)
		gs.GracefulStop()
		hard.Stop()

		return nil
	})

	// WHEP.
	w, err := newWhepServer(r)
	if err != nil {
		return err
	}
	r.whep = w
	httpSrv := &http.Server{Handler: w, ReadHeaderTimeout: 30 * time.Second}
	g.Go(func() error {
		var err error
		if whepTls != nil {
			httpSrv.TLSConfig = whepTls
			err = httpSrv.ServeTLS(wl, "", "")
		} else {
			err = httpSrv.Serve(wl)
		}
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}

		return err
	})
	g.Go(func() error {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		w.closeAll()

		return httpSrv.Shutdown(shut)
	})

	r.log.Info("serving", "ingest", r.IngestAddr, "whep", r.WhepAddr, "tls", tlsCfg != nil, "whep_cert", r.cfg.WhepCertFile)
	close(r.Ready)

	g.Go(func() error { return r.heartbeats(ctx) })
	g.Go(func() error {
		return r.keys.Poll(ctx, r.client, func(err error) {
			if !r.agent.Joining() {
				r.log.Warn("keys", "err", err.Error())
			}
		})
	})

	return g.Wait()
}

// tlsConfigs are the listeners' TLS: the host certificate for ingest,
// which producers verify against the shale CA (§39.7), and for WHEP the
// external certificate when one is configured, for browsers that trust
// only the public CAs (§33.5). Nil, nil in development mode.
func (r *Relay) tlsConfigs() (ingest, whep *tls.Config, err error) {
	if r.cfg.Dev {
		return nil, nil, nil
	}
	cert, err := r.agent.Certificate()
	if err != nil {
		return nil, nil, err
	}
	if cert == nil {
		return nil, nil, errors.New("no host certificate")
	}

	host := &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			c, err := r.agent.Certificate()
			if err != nil || c == nil {
				return cert, nil
			}

			return c, nil
		},
	}
	// Ingest asks for a client certificate and verifies none at the
	// handshake: a producer is authorized by its publish token alone, as
	// before, and a satellite's feed token is good only from the satellite
	// it names, which the stream checks (peerIs, §39.7). WHEP never asks:
	// a browser asked for one may ask its user to pick one.
	ingest = host.Clone()
	ingest.ClientAuth = tls.RequestClientCert
	if r.whepCert == nil {
		return ingest, host, nil
	}
	whep = &tls.Config{
		MinVersion:     tls.VersionTLS12,
		NextProtos:     []string{"h2", "http/1.1"},
		GetCertificate: r.whepCert.GetCertificate,
	}

	return ingest, whep, nil
}

// ---- the CP connection --------------------------------------------------

func (r *Relay) client(ctx context.Context) (*grpc.ClientConn, error) {
	r.connMu.Lock()
	defer r.connMu.Unlock()
	if r.conn != nil {
		return r.conn, nil
	}
	c, err := r.agent.Dial(ctx)
	if err != nil {
		return nil, err
	}
	r.conn = c

	return c, nil
}

func (r *Relay) resetClient() {
	r.connMu.Lock()
	defer r.connMu.Unlock()
	if r.conn != nil {
		r.conn.Close()
		r.conn = nil
	}
}

// advertised is an address as the CP should hand it out: the override, or
// the bound address.
func (r *Relay) advertised(bound string) string {
	if r.cfg.Advertise != "" {
		_, port, err := net.SplitHostPort(bound)
		if err == nil {
			if h, _, err := net.SplitHostPort(r.cfg.Advertise); err == nil && h != "" {
				return net.JoinHostPort(h, port)
			}

			return net.JoinHostPort(r.cfg.Advertise, port)
		}
	}

	return bound
}

// advertisedWhep is the WHEP address as the CP should hand it out:
// `whep_advertise` with its own port when it has one and the bound port
// when not, else what `advertise` makes of it.
func (r *Relay) advertisedWhep(bound string) string {
	v := r.cfg.WhepAdvertise
	if v == "" {
		return r.advertised(bound)
	}
	h, p, err := net.SplitHostPort(v)
	if err == nil && h != "" && p != "" {
		return v
	}
	if err != nil {
		// A host alone, an IPv6 one maybe in brackets.
		h = strings.TrimSuffix(strings.TrimPrefix(v, "["), "]")
	}
	_, port, err := net.SplitHostPort(bound)
	if err != nil || h == "" {
		return r.advertised(bound)
	}

	return net.JoinHostPort(h, port)
}

func (r *Relay) joinCall(ctx context.Context, conn *grpc.ClientConn, hj *api.HostJoin) (hostagent.Answer, error) {
	resp, err := api.NewRelayServiceClient(conn).Join(ctx, api.RelayJoinRequest_builder{
		Host:          hj,
		Interfaces:    hostagent.Interfaces(),
		IngestAddress: r.advertised(r.IngestAddr),
		WhepAddress:   r.advertisedWhep(r.WhepAddr),
	}.Build())
	if err != nil {
		return hostagent.Answer{}, err
	}

	return hostagent.Answer{JoinAnswer: resp.GetAnswer(), Keys: resp.GetKeys()}, nil
}

// admit joins until the relay holds a certificate the CP takes (§33.4),
// and goes on as whoever that certificate names: the row it had, or a new
// one once an operator erased that or the CP lost it. Meanwhile it
// serves: tokens signed for the row it had are good until they end.
func (r *Relay) admit(ctx context.Context) error {
	ans, err := r.agent.Admit(ctx, r.joinCall)
	if err != nil {
		return err
	}
	r.keys.Apply(ans.Keys)
	id := r.agent.Id()
	r.idMu.Lock()
	r.id = id
	r.idMu.Unlock()
	r.resetClient()
	r.log.Info("relay", "id", id.String())

	return nil
}

func (r *Relay) heartbeats(ctx context.Context) error {
	t := time.NewTicker(r.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		if r.agent.MustJoin() {
			if err := r.admit(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				r.log.Warn("join", "err", err.Error())
			}
		}
		err := r.heartbeat(ctx)
		r.agent.Answered(err)
		if err != nil {
			r.log.Warn("heartbeat", "err", err.Error())
			r.resetClient()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (r *Relay) heartbeat(ctx context.Context) error {
	conn, err := r.client(ctx)
	if err != nil {
		return err
	}
	leaf, _ := r.agent.Leaf()
	serial := ""
	if leaf != nil {
		serial = pki.Serial(leaf)
	}
	st := r.sources.status()
	r.m.attached.Record(ctx, int64(st.GetAttachedProducers()))
	r.m.active.Record(ctx, int64(st.GetActiveSources()))
	r.m.viewers.Record(ctx, int64(st.GetViewers()))
	r.m.rewind.Record(ctx, st.GetRewindBytes())
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r.m.cpu.Record(ctx, hostagent.Load())
	resp, err := api.NewRelayServiceClient(conn).Heartbeat(cctx, api.RelayHeartbeatRequest_builder{
		CertSerial:    serial,
		CaHash:        r.agent.BundleHash(),
		KeyIds:        r.keys.Kids(),
		Status:        st,
		Interfaces:    hostagent.Interfaces(),
		IngestAddress: r.advertised(r.IngestAddr),
		WhepAddress:   r.advertisedWhep(r.WhepAddr),
		Version:       hostagent.Version,
	}.Build())
	if err != nil {
		return err
	}
	if resp.GetRenewCertificate() || r.agent.NeedsRenewal(time.Now()) {
		if err := r.agent.Renew(ctx, conn, func(ctx context.Context, conn *grpc.ClientConn, csr []byte) ([]byte, []byte, error) {
			v, err := api.NewRelayServiceClient(conn).RenewCertificate(ctx, api.RelayRenewCertificateRequest_builder{Csr: csr}.Build())
			if err != nil {
				return nil, nil, err
			}

			return v.GetCertificate(), v.GetCaBundle(), nil
		}); err != nil {
			r.log.Warn("renew certificate", "err", err.Error())
		} else {
			r.log.Info("certificate renewed")
			r.resetClient()
		}
	}

	return nil
}

// verify checks a token for this relay and one of the operations.
func (r *Relay) verify(tok string, ops ...api.TokenOp) (*api.TokenClaims, error) {
	c, err := r.keys.Verifier.Verify(tok)
	if err != nil {
		return nil, err
	}
	if err := token.Check(c, r.Id().Bytes(), ops...); err != nil {
		return nil, err
	}

	return c, nil
}

// peerIs says the ingest stream's caller is the host `id`: its client
// certificate verifies against the CA bundle the relay holds, is good for a
// client, and names that host (§39.7). Development mode is plaintext and has
// no certificate to read, as everywhere (§34.7).
func (r *Relay) peerIs(ctx context.Context, id pdid.Id) error {
	if r.cfg.Dev {
		return nil
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		return errors.New("no peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.PeerCertificates) == 0 {
		return errors.New("no client certificate")
	}
	pool, err := r.agent.TrustPool()
	if err != nil || pool == nil {
		return errors.New("no CA bundle to verify the caller against")
	}
	chain := info.State.PeerCertificates
	opts := x509.VerifyOptions{Roots: pool, Intermediates: x509.NewCertPool(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	for _, c := range chain[1:] {
		opts.Intermediates.AddCert(c)
	}
	if _, err := chain[0].Verify(opts); err != nil {
		return err
	}
	if got, ok := pki.IdOf(chain[0]); !ok || got != id {
		return fmt.Errorf("the certificate names %s", got)
	}

	return nil
}

func errorf(format string, args ...any) error { return fmt.Errorf(format, args...) }
