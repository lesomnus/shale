package cmd

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"google.golang.org/grpc/credentials/insecure"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lesomnus/otx/log"
	"github.com/protobuf-orm/ent/dialect"
	entsql "github.com/protobuf-orm/ent/dialect/sql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/auth/authsession"
	"github.com/lesomnus/payday/frame"
	"github.com/lesomnus/payday/gate"
	"github.com/lesomnus/payday/grpcx"
	"github.com/lesomnus/payday/pdid"
	"github.com/lesomnus/payday/serve"
	"github.com/lesomnus/payday/spin"
	"github.com/lesomnus/payday/watch"
	"github.com/lesomnus/payday/web"

	"github.com/lesomnus/roster/terminal"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/internal/ent"
	"github.com/lesomnus/shale/internal/hostagent"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/internal/proxyproto"
	"github.com/lesomnus/shale/server/bare"
	"github.com/lesomnus/shale/server/core"
	"github.com/lesomnus/shale/server/pd"
	"github.com/lesomnus/shale/web/console"
)

// Surface is which API a listener serves (§35.2).
type Surface int

const (
	// SurfaceTenant is producers, readers, and tenant admins: the wall is on.
	SurfaceTenant Surface = iota
	// SurfaceCluster is Storage Nodes, Relays, and cluster operators: spans
	// tenants; internal network only.
	SurfaceCluster
)

// Files in the CP's state directory (§34.3).
const (
	CaCertFile = "ca.crt"
	CaKeyFile  = "ca.key"
	CpCertFile = "cp.crt"
	CpKeyFile  = "cp.key"
)

// Server is a built Control Plane: the database it runs on and the two
// stacks it answers through.
type Server struct {
	// exports carries media only when explicitly enabled; the ordinary
	// control-plane read path remains a metadata service.
	exports http.Handler
	Db      *sql.DB
	Ent     *ent.Client
	// Drv is what the client was built on, kept because a transaction is
	// begun on a driver.
	Drv     dialect.Driver
	Dialect string
	Watch   *watch.Watch

	// Walled is what a caller reaches, and Ungated is what the deployment
	// does its own work through. Never hand Ungated to anything a caller can
	// reach.
	Walled  api.Server
	Ungated api.Server

	// Deps is what the core layer was built with; the CLI's own commands and
	// tests read the same keys and CA.
	Deps  *core.Deps
	Sites *core.Sites
	Jobs  *core.Jobs
	// Directives is the leader's traffic toward the nodes (§34.9).
	Directives *core.Directives
	// Dns is the leader's upkeep of the `dns` address resolver's records
	// (§34.10).
	Dns *core.DnsRecords
	// Leader is the lease over PostgreSQL; nil on SQLite, where this
	// process is the only one.
	Leader *Leader

	// CA is the built-in CA, nil before `shale init`.
	CA *pki.CA
	// Kek is nil before `shale init`.
	Kek core.Kek

	// ClusterTenant holds the cluster operators; Nil before init.
	ClusterTenant pdid.Id

	// Auth is how a credential is read on each surface: that surface's
	// session cookie, mTLS, and in development the plain header.
	Auth map[Surface]auth.Handler
	// Sessions mints and reads the cookies people sign in with, one per
	// surface. The two listeners are neighbouring ports of one host and a
	// browser keeps cookies by host, not by port, so under one name the
	// cluster sign-in would overwrite the tenant one (§40.1). Empty before
	// init, when there is no KEK to seal them under.
	Sessions map[Surface]*authsession.Sessions

	// Identity is roster, where people and tenants are (§33.1), at the
	// address `auth.roster` names: Shale runs none of its own.
	Identity *identity.Store
	// Operators is what roster grants people, when `auth.operators` says
	// so; nil is the rule before it, the cluster tenant's people.
	Operators *identity.Operators
	// Basics writes down at roster what everybody who signs in holds, and
	// puts each person in Shale's group there, where `auth.operators` is
	// set and its reads are everybody's (§33.1); nil otherwise.
	Basics *identity.Basics
	// oidcClient is the client `auth.oidc`'s issuer is called with: nil
	// for the system's roots, one trusting `auth.oidc.ca_file` otherwise.
	oidcClient *http.Client
	// terminal is where people sign in from a command line
	// (`auth.terminal`), and bearers reads what they present after: an
	// access token of the issuer's or a key of roster's.
	terminal terminal.Way
	bearers  *identity.Bearers
	// delegationAccess reads the access token an app hands over for the
	// person it views for (§33.8); nil when no app does.
	delegationAccess auth.Handler
	// standing is what roster says of the people sessions name, asked on
	// every call a session makes and kept a short while (§33.7).
	standing *standing
	// keys is what roster says of the keys people present for Shale on
	// the tenant API (§33.1); nil without roster.
	keys *keys
	// provisionMu serializes making rows for people, so two first sign-ins
	// of a tenant do not both become its admin.
	provisionMu sync.Mutex
	// elsewhere is what was said of a tenant roster names by another
	// identifier (#322), so it is said once.
	elsewhere elsewhere

	// Spin is whatever this deployment has to run besides answering.
	Spin []any

	cfg       Config
	httpMu    sync.Mutex
	httpAddrs map[Surface]string

	// cp is the CP's own certificate (§33.5), loaded on first use.
	cpMu sync.Mutex
	cp   *cpCert
}

// noFile says a file is not there, or could not be there: a platform
// without a file system answers ENOSYS to every open.
func noFile(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOSYS)
}

// Build opens the database and stacks the servers.
func Build(ctx context.Context, c Config) (*Server, error) {
	if err := c.Export.check(c.IsDev()); err != nil {
		return nil, err
	}
	// Patch is an API here, for the rows §32 says people and operators edit
	// (a set's retention, a relay's labels, a tenant's share); what each
	// caller may patch is the gate policy's decision (gatepolicy.go), so
	// payday's blanket refusal of general writes is lifted.
	c.Server.AllowGeneralWrites = true
	c.Cluster.AllowGeneralWrites = true
	// The trail's retention (§26.5), refused here rather than at the first
	// pass a day later: a window with nowhere to put what leaves it, or a
	// kind this app does not have, is found while somebody is watching.
	policy, err := c.Audit.Policy()
	if err != nil {
		return nil, err
	}
	// And what the trail keeps of each kind's writes (`audit.content`,
	// §26.5), which is the deployment's to say: by default what a write set,
	// with no value of a field declared personal.
	content, err := c.Audit.Contents()
	if err != nil {
		return nil, err
	}
	if c.Db.Driver == "" {
		return nil, errors.New("no database is configured: name one with db.driver and db.dsn (SHALE_DB_DRIVER, SHALE_DB_DSN; `sqlite3` or `pgx`), or pass `--dev <dir>` for development mode, which keeps its own under that directory")
	}
	db, dia, err := c.Db.Open(ctx)
	if err != nil {
		return nil, err
	}

	drv := inTurns(entsql.OpenDB(dia, db))
	client := ent.NewClient(ent.Driver(drv))

	b, err := c.Watch.Build(ctx, c.Db)
	if err != nil {
		db.Close()
		return nil, err
	}
	w := watch.New(b)

	// A build that fails from here gives back the broker, and roster once
	// it is open, and not the pool alone. Each failure below closes `db`,
	// which was everything there was to close until a broker could be
	// closed (lesomnus/payday#323): on `postgres` it is two connections
	// outside the pool, and they stayed; so did roster's connection where
	// the failure came after it opened and its line closed `db` alone.
	// Said once here rather than beside each of those lines.
	var s *Server
	built := false
	defer func() {
		if built {
			return
		}
		_ = w.Close()
		if s != nil {
			_ = s.Identity.Close()
		}
	}()

	// The trail records what people do; the system's own writes are not
	// evidence of anybody's decision (§26.5).
	rec := bare.Recorders{core.TrailOfPeople(pd.Recorder(content)), pd.WatchRecorder(w)}
	if c.Watch.Outbox {
		rec = append(rec, pd.OutboxRecorder())
	}
	opts := []bare.Option{bare.WithMinter(pd.Minter()), bare.WithRecorder(rec)}

	// The server with no wall, which the deployment works through.
	sink, err := pd.NewSink(client, opts...)
	if err != nil {
		db.Close()
		return nil, err
	}
	ungated, err := api.Build(sink.WithWatch(w), pd.AuditBuild())
	if err != nil {
		db.Close()
		return nil, err
	}

	s = &Server{Db: db, Ent: client, Drv: drv, Dialect: dia, Watch: w, Ungated: ungated, cfg: c, httpAddrs: map[Surface]string{}}

	// The CA and the KEK, when `shale init` has made them.
	dir := c.StateDir("control")
	// Neither is there before `shale init`, and neither can be where
	// there is no file system at all (the sandbox, §40): both are "not
	// yet" rather than errors.
	if ca, err := pki.Load(filepath.Join(dir, CaCertFile), filepath.Join(dir, CaKeyFile)); err == nil {
		s.CA = ca
	} else if !noFile(err) {
		db.Close()
		return nil, err
	}
	if kek, err := core.LoadKek(dir); err == nil {
		s.Kek = kek
	} else if !noFile(err) {
		db.Close()
		return nil, err
	}

	// Who people are: roster, which runs elsewhere (§33.1), or nobody but
	// the rows the sandbox makes itself.
	if !c.Auth.Roster.None {
		s.Identity, err = identity.Open(c.Auth.Roster, slog.Default())
		if err != nil {
			db.Close()
			return nil, err
		}
	} else if c.Auth.Operators.On() || c.Auth.Oidc.On() {
		db.Close()
		return nil, errors.New("auth: operators and single sign-on are roster's, and there is no identity store")
	}
	if c.Auth.Operators.On() {
		s.Operators, err = identity.NewOperators(s.Identity, c.Auth.Operators, slog.Default())
		if err != nil {
			db.Close()
			return nil, err
		}
	}

	if s.Operators != nil && !c.Auth.Operators.GrantedReads() {
		s.Basics = identity.NewBasics(s.Identity, core.BasicMethods(), basicsMade{s}, slog.Default())
	}

	if err := c.Auth.Delegation.check(c.Auth); err != nil {
		db.Close()
		return nil, err
	}
	if c.Auth.SsoOnly && !c.Auth.Oidc.On() {
		db.Close()
		return nil, errors.New("auth.sso_only: there is no issuer to sign in through (auth.oidc.issuer), so nobody could sign in")
	}
	if err := c.Auth.Oidc.Check(c.IsDev()); err != nil {
		db.Close()
		return nil, err
	}
	if err := c.Auth.checkUntyped(); err != nil {
		db.Close()
		return nil, err
	}
	if s.terminal, err = c.Auth.way(); err != nil {
		db.Close()
		return nil, err
	}
	if c.Auth.Oidc.On() {
		if s.oidcClient, err = c.Auth.Oidc.HTTPClient(); err != nil {
			db.Close()
			return nil, err
		}
	}
	if c.Auth.Delegation.On() {
		if s.delegationAccess, err = newAccess(ctx, c.Auth.Oidc.Issuer, c.Auth.Delegation.Audience, c.Auth.Oidc.UntypedAccessToken, s.oidcClient); err != nil {
			db.Close()
			return nil, err
		}
	}

	// The cluster tenant, once there is one here; Prepare asks roster
	// for it otherwise, once the database can hold the answer.
	alias := s.clusterAlias()
	if t, err := ungated.Tenant().Get(ctx, api.TenantGetRequest_builder{Ref: api.TenantRef_builder{Alias: &alias}.Build()}.Build()); err == nil {
		s.ClusterTenant, _ = pdid.From(t.GetId())
	}

	deps := &core.Deps{
		Ent:           client,
		Drv:           drv,
		Own:           ungated,
		Recorder:      rec,
		Keys:          core.NewKeys(s.Kek, ungated, nil),
		CA:            s.CA,
		ClusterTenant: s.ClusterTenant,
		Identity:      s.Identity,
		Readopt:       c.Control.Readopt,
		Dev:           c.IsDev(),
		Log:           slog.Default(),
		M:             core.NewMetrics(ctx),

		NodeDownAfter:      c.Control.NodeDownAfter,
		RelayDownAfter:     c.Control.RelayDownAfter,
		SatelliteDownAfter: c.Control.SatelliteDownAfter,
		SinkAutoAdoptAfter: c.Control.SinkAutoAdoptAfter,
		AllocationTTL:      c.Control.AllocationTTL,
		CaRolloverBefore:   c.Control.CaRolloverBefore,
		CaSettle:           c.Control.CaSettle,

		JoinLimits: core.JoinLimits{
			Rate:       c.Control.JoinLimit.Rate,
			Burst:      c.Control.JoinLimit.Burst,
			Pending:    c.Control.JoinPendingMax,
			PerAddress: c.Control.JoinPendingPerAddress,
			TTL:        c.Control.JoinPendingTTL,
		},
	}
	// The same recoverable CP KEK protects signing keys and camera credentials
	// through independent domain-separated keys. Resolve it lazily: init may
	// create the KEK after the server is assembled; a missing key fails closed.
	deps.Credentials = s.cameraCredentialFactory(ungated)
	deps.PrepareCameraEnrollment = s.prepareCameraEnrollment
	// And a dns address policy's TSIG secret (§34.10), under a key of its
	// own derived in the core layer, read as lazily.
	deps.Kek = func() core.Kek { return s.Kek }
	if c.Export.Enabled {
		deps.ExportURL = func() string { return c.Export.endpoint() }
	}
	if c.Control.AutoAdopt {
		deps.AutoAdopt = func(kind pdid.Domain, _ *api.HostJoin, _ string) bool {
			return kind == core.DomNode || kind == core.DomRelay || kind == core.DomSatellite
		}
	}
	deps.Operators, deps.Reads = s.operators(), c.Auth.Operators.GrantedReads()
	deps.KeyRemembered = c.Auth.Operators.Ttl
	// Who is of the company is roster's answer (§33.1): a proved address
	// at a mail domain the tenant names there. With no identity store,
	// nobody: a COMPANY site shows its cameras to its members and to
	// whoever sees every site.
	deps.Company = core.NoCompany{}
	if s.Identity != nil {
		deps.Company = identity.NewCompany(s.Identity, c.Auth.Company, slog.Default())
	}
	if c.Auth.Delegation.On() {
		deps.Delegations, deps.DelegationConfig = delegations{s}, c.Auth.Delegation.core()
	}
	deps.Reaches = core.NewReaches(deps)
	s.Deps = deps
	s.Sites = core.NewSites(deps)
	s.Sites.Operators = s.operators()

	// The stack a caller reaches: the wall and the site axis on the sink,
	// and beside them a key's list of cameras (§33.1: a call made with a
	// key that carries one sees what its person sees and, of that, what
	// the list names; a person's lists are their own); then Shale's own
	// layer, the trail, and the gate outermost so nothing behind it asks
	// again. The gate stacks the layer that clears secrets on the way out
	// directly beneath itself.
	walled, err := pd.NewSink(client, append(opts, bare.WithScope(bare.Scopes{pd.Wall(), pd.Grouped(s.Sites.Of), deps.Reaches.Scope()}))...)
	if err != nil {
		db.Close()
		return nil, err
	}
	stacked, err := api.Build(walled.WithWatch(w), core.Build(deps), pd.AuditBuild(), pd.GateBuild())
	if err != nil {
		db.Close()
		return nil, err
	}
	s.Walled = stacked
	if c.Export.Enabled {
		s.exports, err = s.exportHandler()
		if err != nil {
			db.Close()
			return nil, err
		}
	}

	s.Jobs = core.NewJobs(deps)
	if c.Control.JobsEvery > 0 {
		s.Jobs.Every = c.Control.JobsEvery
	}
	deps.DialNode = s.nodeDialer()
	s.Directives = core.NewDirectives(deps)
	s.Dns = core.NewDnsRecords(deps)
	if c.Control.DirectivesEvery > 0 {
		s.Directives.Every = c.Control.DirectivesEvery
		s.Dns.Every = c.Control.DirectivesEvery
	}
	if c.Control.DnsSyncEvery > 0 {
		s.Dns.SyncEvery = c.Control.DnsSyncEvery
	}
	if dia == "postgres" {
		// Several CP processes share the database: one of them leads
		// (§34.9).
		s.Leader = NewLeader(db, slog.Default())
		s.Jobs.Leader = s.Leader.Is
		s.Directives.Leader = s.Leader.Is
		s.Dns.Leader = s.Leader.Is
	}
	s.Spin = append(s.Spin, s.Jobs, s.Directives, s.Dns)
	if c.Auth.Delegation.On() || !c.Auth.Roster.None {
		s.Spin = append(s.Spin, spin.Func(s.followStanding))
	}
	switch {
	case s.Basics != nil:
		// The basics at roster (§33.1), kept in every tenant served once
		// at start, and after it when a tenant is first served. Every
		// process does it; a second at once is no error.
		s.Spin = append(s.Spin, spin.Called("shale.basics", spin.InEveryProcess(spin.Func(s.Basics.Keep))))
	case s.Operators != nil:
		// Reads granted: Shale writes none of it, and says once what an
		// earlier `everybody` left at roster.
		left := identity.NewBasics(s.Identity, core.BasicMethods(), nil, slog.Default())
		s.Spin = append(s.Spin, spin.Called("shale.basics", spin.InEveryProcess(spin.Func(left.Left))))
	}
	if c.Watch.Outbox && b != nil {
		s.Spin = append(s.Spin, pd.Drain(client, b, c.Watch.Every()))
	}
	if policy.On() {
		slog.Info("trail: retention", "policy", policy.String())
		var leader func(context.Context) bool
		if s.Leader != nil {
			leader = s.Leader.Is
		}
		s.Spin = append(s.Spin, core.TrailSweep(pd.TrailStore(client), policy, leader))
	}

	// Who is calling: a session cookie, a person's key for Shale, the
	// command line's access token, the certificate, and in development the
	// plain header (§33.1). Sessions are sealed into the cookie under a
	// key derived from the KEK, so every CP process reads them alike -- one
	// key per surface, so a cookie one listener minted opens nothing on the
	// other whatever name it is presented under.
	s.Sessions = map[Surface]*authsession.Sessions{}
	s.Auth = map[Surface]auth.Handler{}
	if s.Kek != nil {
		s.standing = newStanding(s.Identity, c.Auth.Operators.Ttl)
		for _, surface := range []Surface{SurfaceTenant, SurfaceCluster} {
			sealed, err := authsession.NewSealed(sessionKey(s.Kek, surface))
			if err != nil {
				db.Close()
				return nil, err
			}
			opts := []authsession.Option{
				authsession.WithCookie(sessionCookie(surface, c.IsDev())),
				authsession.WithLifetime(24 * time.Hour),
				authsession.WithIdle(0),
			}
			if c.IsDev() {
				opts = append(opts, authsession.Insecure())
			}
			s.Sessions[surface] = authsession.New(sealed, opts...)
		}
	}
	if s.Identity != nil {
		v := identity.BearerConfig{Issuer: s.terminal.Issuer, Audience: s.terminal.Audience, ClientId: s.terminal.ClientId, Http: s.oidcClient}
		if s.bearers, err = s.Identity.Bearers(ctx, v); err != nil {
			db.Close()
			return nil, err
		}
		s.keys = newKeys(s.bearers, c.Auth.Operators.Ttl)
	}
	for _, surface := range []Surface{SurfaceTenant, SurfaceCluster} {
		var hs []auth.Handler
		if ss := s.Sessions[surface]; ss != nil {
			hs = append(hs, s.sessionHandler(ss))
		}
		if s.keys != nil {
			// `Authorization: Bearer rt_…`, a key roster minted a person
			// for Shale; anything else goes on to the handlers after it.
			h := s.keys.handler()
			if surface == SurfaceCluster {
				h = whole(h)
			}
			hs = append(hs, h)
		}
		if s.terminal.Issuer != "" {
			// `Authorization: Bearer <JWT>`, the command line's access
			// token; a bearer of another shape goes on to the handlers
			// after it.
			hs = append(hs, s.tokenHandler())
		}
		hs = append(hs, auth.MTls())
		if c.IsDev() {
			hs = append(hs, auth.Plain())
		}
		s.Auth[surface] = auth.Seq(hs...)
	}

	built = true

	return s, nil
}

// keyEnds is keys.ends where keys are taken, and nothing where they are not.
func (s *Server) keyEnds() grpc.UnaryServerInterceptor {
	if s.keys == nil {
		return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(ctx, req)
		}
	}

	return s.keys.ends()
}

// keyStreams is keys.streams where keys are taken, and nothing where they
// are not.
func (s *Server) keyStreams() grpc.StreamServerInterceptor {
	if s.keys == nil {
		return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, ss)
		}
	}

	return s.keys.streams()
}

// operators is the grant lookup as the policies take it: nil, and not a
// nil pointer inside an interface, where operators are a tenant.
func (s *Server) operators() core.Operators {
	if s.Operators == nil {
		return nil
	}

	return s.Operators
}

// sessionCookie names one surface's session cookie. The `__Host-` prefix
// is what makes a browser refuse the cookie unless it is Secure, without a
// Domain and pathed at `/`; development mode serves plain HTTP, where a
// browser would not store one, so it goes without.
func sessionCookie(surface Surface, dev bool) string {
	name := "shale_tenant"
	if surface == SurfaceCluster {
		name = "shale_cluster"
	}
	if dev {
		return name
	}

	return "__Host-" + name
}

// sessionKey derives one surface's session sealing key from the KEK, so
// the KEK itself never leaves the key ring. A key per surface, so what the
// tenant listener sealed -- for anybody of any tenant -- does not open on
// the cluster listener, which signs in operators only (§33.1).
func sessionKey(kek core.Kek, surface Surface) []byte {
	return derive(kek, "shale session "+surfaceName(surface))
}

func derive(kek core.Kek, label string) []byte {
	h := hmac.New(sha256.New, kek)
	h.Write([]byte(label))

	return h.Sum(nil)
}

// login is password sign-in on one surface's listener: on the cluster's,
// operators only, as through the issuer (§33.1).
func (s *Server) login(surface Surface) authsession.Verify {
	return func(ctx context.Context, r *http.Request) (authsession.Session, error) {
		v, p, err := s.password(ctx, r)
		if err != nil {
			return authsession.Session{}, err
		}
		if surface == SurfaceCluster {
			if err := s.mayOperate(ctx, surface, p.Tenant, p.Id); err != nil {
				s.Deps.Log.WarnContext(ctx, "session: cluster sign-in refused", "tenant", p.TenantAlias, "alias", p.Alias, "err", err.Error())
				return authsession.Session{}, err
			}
		}
		if _, err := s.Provision(ctx, p); err != nil {
			return authsession.Session{}, err
		}

		return v, nil
	}
}

// password is what checking a secret means here (§33.1): roster checks it.
func (s *Server) password(ctx context.Context, r *http.Request) (authsession.Session, identity.Person, error) {
	if !s.passwordOn() {
		// SSO only (`auth.sso_only`): a password is refused before it is
		// read, so nothing here learns whether it was right.
		return authsession.Session{}, identity.Person{}, errors.New("password sign-in is off here: sign in through SSO")
	}
	var body struct{ Tenant, Alias, Password string }
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil {
		return authsession.Session{}, identity.Person{}, err
	}
	if body.Tenant == "" || body.Alias == "" || body.Password == "" {
		return authsession.Session{}, identity.Person{}, errors.New("tenant, alias, and password are required")
	}
	// roster checks the password (§33.1); the person it vouches for gets
	// their rows here if this is their first time.
	p, err := s.Identity.Verify(ctx, body.Tenant, body.Alias, body.Password)
	if err != nil {
		if errors.Is(err, identity.ErrRefused) || errors.Is(err, identity.ErrNoTenant) || errors.Is(err, identity.ErrNoPerson) {
			return authsession.Session{}, identity.Person{}, errors.New("no such person, or wrong password")
		}

		return authsession.Session{}, identity.Person{}, err
	}

	return issued(authsession.Session{Id: p.Id.String(), TenantId: p.Tenant.String(), Grant: frame.Whole()}), p, nil
}

// Close gives back what the server holds: the leader's lease, roster, the
// Watch's broker and the pool, in that order. The broker is closed before
// the pool, as payday's own scaffold does: on `watch.broker: postgres` it
// is a listener and a publisher with a connection each, outside the pool,
// which nothing ended until the process did (lesomnus/payday#323), so a
// suite that builds a server a test ran out of PostgreSQL's connections.
// A stream still open is cut as when the broker loses its database.
//
// Each is attempted and the first error is answered: a broker that would
// not close is not a reason to keep the pool.
func (s *Server) Close() error {
	if s.Leader != nil {
		s.Leader.Close()
	}
	if s.Identity != nil {
		s.Identity.Close()
	}
	err := s.Watch.Close()
	if e := s.Db.Close(); err == nil {
		err = e
	}

	return err
}

// tlsConfig is the CP's server TLS: external files when configured, else
// the certificate `shale init` issued from the built-in CA. Client
// certificates are verified when given, so people without one still get in
// through a session (§33.5). Nil means plaintext, which only development
// mode allows.
func (s *Server) tlsConfig() (*tls.Config, error) {
	c := s.cfg
	if c.IsDev() && c.Control.CertFile == "" {
		// Development mode is plaintext (§33.5), so the hosts in the same
		// process and the CLI need no certificates.
		return nil, nil
	}
	cp, err := s.cpCertificate()
	if err != nil {
		if c.IsDev() && errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}

		return nil, fmt.Errorf("control plane certificate: %w (run `shale init`, or set control.cert_file)", err)
	}

	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.VerifyClientCertIfGiven,
		NextProtos: []string{"h2", "http/1.1"},
		// From the CA that issues now, through a rollover (§33.5).
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return cp.Certificate(), nil },
	}
	// And a host's certificate from any CA of the bundle.
	s.trustCurrent(cfg)

	return cfg, nil
}

// cpCertificate is the CP's own certificate, loaded the first time it is
// asked for.
func (s *Server) cpCertificate() (*cpCert, error) {
	s.cpMu.Lock()
	defer s.cpMu.Unlock()
	if s.cp != nil {
		return s.cp, nil
	}
	certFile, keyFile := s.cpKeyPair()
	cp, err := newCpCert(s.Deps.Authorities(), certFile, keyFile, s.cfg.Control.Names, s.Deps.Now, s.Deps.Log)
	if err != nil {
		return nil, err
	}
	s.cp = cp

	return cp, nil
}

// actorLimiter is the per-actor limiter of `control.actor_limit`, or
// nothing.
func (s *Server) actorLimiter() grpcx.Limiter {
	l := s.cfg.Control.ActorLimit
	if !l.Limits() {
		return nil
	}

	return grpcx.NewLimiter(l.Rate, l.BurstOr())
}

// byActor keys a limiter by who is calling (§35.1); a public call is not
// counted.
func byActor(ctx context.Context, _ string) string {
	f, ok := frame.From(ctx)
	if !ok {
		return ""
	}

	return f.Actor.String()
}

// cpKeyPair is the CP's own certificate: external files when configured,
// else what `shale init` issued from the built-in CA.
func (s *Server) cpKeyPair() (string, string) {
	c := s.cfg
	if c.Control.CertFile != "" {
		return c.Control.CertFile, c.Control.KeyFile
	}
	dir := c.StateDir("control")

	return filepath.Join(dir, CpCertFile), filepath.Join(dir, CpKeyFile)
}

// nodeDialer opens a node's control API for the leader's directives
// (§34.9, §35.7): mTLS with the CP's certificate, and the peer must be the
// node it claims to be, whatever address it was dialed on. Development mode
// is plaintext.
func (s *Server) nodeDialer() func(ctx context.Context, addr string, id pdid.Id) (*grpc.ClientConn, error) {
	return func(ctx context.Context, addr string, id pdid.Id) (*grpc.ClientConn, error) {
		if s.cfg.IsDev() && s.cfg.Control.CertFile == "" {
			return grpc.NewClient(addr, hostagent.Keepalive(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		}
		cp, err := s.cpCertificate()
		if err != nil {
			return nil, fmt.Errorf("control plane certificate: %w", err)
		}
		cfg := &tls.Config{
			GetClientCertificate: cp.ClientCertificate,
			MinVersion:           tls.VersionTLS12,
			NextProtos:           []string{"h2"},
			InsecureSkipVerify:   true, // verified by name below, not by address
			// Against the CA set as it is at each handshake: a node
			// renewed from the next CA during a rollover still verifies
			// (§33.5).
			VerifyPeerCertificate: func(raw [][]byte, chains [][]*x509.Certificate) error {
				return pki.VerifyPeer(s.trustPool(), id)(raw, chains)
			},
		}

		return grpc.NewClient(addr, hostagent.Keepalive(), grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	}
}

// Grpc builds the server every call of one surface arrives at.
func (s *Server) Grpc(ctx context.Context, surface Surface, opts ...grpc.ServerOption) (*grpc.Server, error) {
	c := s.cfg
	sc := c.Server
	var policy gate.Policy = core.TenantPolicy{Operators: s.operators(), Reads: c.Auth.Operators.GrantedReads()}
	if surface == SurfaceCluster {
		sc = c.Cluster
		policy = core.ClusterPolicy{ClusterTenant: s.ClusterTenant, Operators: s.operators()}
	}

	// Heartbeats are a clock, not a request: every storage node and every
	// relay, every few seconds. Their arrive/answer records were most of what
	// the cluster surface logged and said nothing a failed heartbeat would not
	// say on its own.
	//
	// One limiter for the calls and the streams a tenant opens, so that both
	// are one count: each call of `Limiter` makes another.
	limiter := sc.Limiter()
	chain := grpcx.Serving(ctx,
		grpcx.WithDeadline(sc.CallTimeout()),
		grpcx.WithPolled(
			api.NodeService_Heartbeat_FullMethodName,
			api.RelayService_Heartbeat_FullMethodName,
			api.SatelliteService_Heartbeat_FullMethodName,
		),
	).
		// Ahead of who is calling: a Join is nobody's.
		WithUnary(noHostUnary).
		WithStream(noHostStream).
		WithUnary(quietHeartbeats).
		WithUnary(auth.InterceptorUnary(pd.App, s.Auth[surface], Resolver(s), public(surface))).
		WithStream(auth.InterceptorStream(pd.App, s.Auth[surface], Resolver(s), public(surface))).
		WithUnary(s.keyEnds()).
		WithStream(s.keyStreams()).
		WithUnary(s.credential(surface)).
		// A call costs what it asks for (`pd.Cost`): one, but for an AddMany,
		// which costs one for each of its items.
		WithUnary(grpcx.LimitUnary(limiter, gate.ByTenant(), pd.Cost)).
		WithStream(grpcx.LimitStream(limiter, gate.ByTenant())).
		WithUnary(grpcx.LimitUnary(s.actorLimiter(), byActor, pd.Cost)).
		With(gate.Interceptor(policy)).
		With(s.Watch.Interceptor()).
		WithUnary(grpcx.ClosedUnary(sc.Closed()))

	os := append(opts, chain.ServerOptions()...)
	os = append(os, hostagent.KeepaliveServer()...)
	if sc.Tls.Active() {
		vs, err := sc.GrpcOptions()
		if err != nil {
			return nil, err
		}
		os = append(os, vs...)
	} else {
		cfg, err := s.tlsConfig()
		if err != nil {
			return nil, err
		}
		if cfg != nil {
			os = append(os, grpc.Creds(credentials.NewTLS(cfg)))
		}
	}

	// gRPC's own `NewServer` with what a stop needs built in: [Stop] refuses to
	// serve one made without it.
	g := Stop.NewServer(os...)
	switch surface {
	case SurfaceTenant:
		registerTenant(g, s.Walled)
	case SurfaceCluster:
		registerCluster(g, s.Walled)
	}
	healthpb.RegisterHealthServer(g, health.NewServer())

	return g, nil
}

// browserKey marks the context of a call that came in on a surface's HTTP
// listener, the one `allow_web` opens to pages, and not on its API's own.
type browserKey struct{}

// fromBrowsers marks every request of a surface's HTTP listener. The web
// layer hands a call to the same gRPC server with the request's context, so
// the interceptors see it whichever protocol the call was made in.
func fromBrowsers(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), browserKey{}, true)))
	})
}

// noHost refuses a host's own calls on a browser's listener (§35.2): a host
// dials the API's, and a deployment opens this one to wherever its people
// are, which is no place to answer Join from.
func noHost(ctx context.Context, method string) error {
	if ctx.Value(browserKey{}) != nil && core.HostOnly(method) {
		return status.Errorf(codes.PermissionDenied, "%s: a host's call, not served on the listener browsers use; dial the API's own address", method)
	}

	return nil
}

func noHostUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := noHost(ctx, info.FullMethod); err != nil {
		return nil, err
	}

	return handler(ctx, req)
}

func noHostStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := noHost(ss.Context(), info.FullMethod); err != nil {
		return err
	}

	return handler(srv, ss)
}

// public is what a surface serves without a credential it knows: every
// host's Join, and on the tenant API an app's delegation, which proves
// itself (§33.8).
func public(surface Surface) func(string) bool {
	return func(m string) bool {
		return core.Public(m) || (surface == SurfaceTenant && core.IsDelegationEntry(m))
	}
}

// registerTenant mounts the tenant API and nothing else (§35.2).
func registerTenant(g grpc.ServiceRegistrar, s api.Server) {
	api.RegisterSetServiceServer(g, s.Set())
	api.RegisterSourceServiceServer(g, s.Source())
	api.RegisterLaminaServiceServer(g, s.Lamina())
	api.RegisterAttemptServiceServer(g, s.Attempt())
	api.RegisterSiteServiceServer(g, s.Site())
	api.RegisterSiteMemberServiceServer(g, s.SiteMember())
	api.RegisterProducerServiceServer(g, s.Producer())
	api.RegisterReaderServiceServer(g, s.Reader())
	api.RegisterHolderServiceServer(g, s.Holder())
	api.RegisterAuditServiceServer(g, s.Audit())
	api.RegisterDelegationServiceServer(g, s.Delegation())
	api.RegisterCameraNetworkServiceServer(g, s.CameraNetwork())
	api.RegisterCameraDeviceServiceServer(g, s.CameraDevice())
	api.RegisterCameraAssignmentServiceServer(g, s.CameraAssignment())
	api.RegisterCameraBindingServiceServer(g, s.CameraBinding())
	api.RegisterCameraJobServiceServer(g, s.CameraJob())
	api.RegisterCameraWorkerServiceServer(g, s.CameraWorker())
	api.RegisterCameraPresetServiceServer(g, s.CameraPreset())
	api.RegisterCameraPolicyServiceServer(g, s.CameraPolicy())
	api.RegisterCameraCredentialServiceServer(g, s.CameraCredential())
	api.RegisterCameraCredentialVersionServiceServer(g, s.CameraCredentialVersion())
	api.RegisterReachServiceServer(g, s.Reach())
}

// registerCluster mounts the cluster API: its own services, and the tenant
// ones an operator reads and manages across tenants -- but not
// DelegationService, which is an app's on the tenant API alone (§33.8).
func registerCluster(g grpc.ServiceRegistrar, s api.Server) {
	api.RegisterTenantServiceServer(g, s.Tenant())
	api.RegisterNodeServiceServer(g, s.Node())
	api.RegisterRelayServiceServer(g, s.Relay())
	api.RegisterSatelliteServiceServer(g, s.Satellite())
	api.RegisterDeviceServiceServer(g, s.Device())
	api.RegisterSinkServiceServer(g, s.Sink())
	api.RegisterOutboxServiceServer(g, s.Outbox())
	api.RegisterSigningKeyServiceServer(g, s.SigningKey())
	api.RegisterCertificateAuthorityServiceServer(g, s.CertificateAuthority())
	api.RegisterPlacementPolicyServiceServer(g, s.PlacementPolicy())
	api.RegisterUploadPolicyServiceServer(g, s.UploadPolicy())
	api.RegisterAddressPolicyServiceServer(g, s.AddressPolicy())

	api.RegisterHolderServiceServer(g, s.Holder())
	api.RegisterSiteServiceServer(g, s.Site())
	api.RegisterSetServiceServer(g, s.Set())
	api.RegisterSourceServiceServer(g, s.Source())
	api.RegisterProducerServiceServer(g, s.Producer())
	api.RegisterReaderServiceServer(g, s.Reader())
	api.RegisterLaminaServiceServer(g, s.Lamina())
	api.RegisterAttemptServiceServer(g, s.Attempt())
	api.RegisterSiteMemberServiceServer(g, s.SiteMember())
	api.RegisterAuditServiceServer(g, s.Audit())
}

// Listener is one served surface.
type Listener struct {
	Surface Surface
	Addr    string
	// Http is the second listener for browsers, when configured.
	Http *http.Server
}

// Stop is how a control plane stops: `payday/serve`'s times, nine and a half
// seconds at most, under the ten `docker stop` waits before it kills. A
// `Watch` ends only when its client hangs up, so what is still open after the
// grace is cut.
var Stop serve.Stop

// Serve answers one surface on `l`, and on its HTTP listener, until the
// context is done, and lets what it is answering end before it returns, for
// [serve.Stop.Limit] at most.
func (s *Server) Serve(ctx context.Context, surface Surface, l net.Listener) error {
	g, err := s.Grpc(ctx, surface)
	if err != nil {
		return err
	}
	// A trusted proxy in front (an Ingress passing TLS through) says who
	// the client is with the PROXY protocol; the policy names the proxies
	// (§34.10, `trusted_proxies`), and it may change while we serve.
	pl := proxyproto.Listen(l, func(ip net.IP) bool {
		return proxyproto.Trusted(s.Deps.TrustedProxies(ctx))(ip)
	})
	pl.Rejected = func(remote net.Addr, err error) {
		// A trusted proxy's host connecting without a header: its health
		// probes, a scan; that connection ends and the log says so once
		// in a while.
		lg := s.Deps.Log
		if lg == nil {
			lg = slog.Default()
		}
		lg.Debug("proxy protocol: connection rejected", "remote", remote.String(), "err", err.Error())
	}
	l = pl

	h, err := s.listenHttp(ctx, surface, g)
	if err != nil {
		return err
	}

	return Stop.Serve(ctx, serve.Plane{Grpc: g, On: []net.Listener{l}, Http: h})
}

// listenHttp is the second listener for a browser, on the same server (a
// Connect call arrives as JSON over POST and goes through the same
// interceptors and behind the same wall). Nothing opens unless configured.
func (s *Server) listenHttp(ctx context.Context, surface Surface, g *grpc.Server) ([]serve.Http, error) {
	sc := s.cfg.Server
	if surface == SurfaceCluster {
		sc = s.cfg.Cluster
	}
	sessions := s.Sessions[surface]
	if !sc.Http.Serves() {
		// The sign-in endpoint needs a listener: two ports up from the
		// API by default (7402 beside 7400, 7403 beside 7401).
		if sessions == nil {
			return nil, nil
		}
		sc.Http.Addr = defaultHttpAddr(s.cfg.ListenAddr(surface, true))
	}

	h, err := web.New(sc, g)
	if err != nil {
		return nil, err
	}
	// Nil is development mode's plaintext and nothing else: people sign in
	// here, so without a certificate the listener does not open.
	tlsCfg, err := s.tlsConfig()
	if err != nil {
		return nil, fmt.Errorf("the %s HTTP listener: %w", surfaceName(surface), err)
	}
	// Bound before the routes are made: in development a listener's origin
	// is its own address, and a page's sign-in is made for its origin.
	l, err := net.Listen("tcp", sc.Http.Addr)
	if err != nil {
		return nil, err
	}
	s.httpMu.Lock()
	s.httpAddrs[surface] = l.Addr().String()
	s.httpMu.Unlock()
	// Where a person signs in from a command line (§33.1); 404 where nothing
	// is said, and never the console's page.
	h.Handle(terminal.WayPath, s.terminal.Handler())
	// Signing in and out (§33.1).
	if sessions != nil {
		h.Handle("POST /session", sessions.Serve(s.login(surface)))
		h.Handle("DELETE /session", sessions.Serve(s.login(surface)))
		// Who is signed in, how one signs in, and the issuer's routes when
		// there is one (cmd/sso.go).
		own := s.origin(surface)
		var page *authoidc.Page
		if s.cfg.Auth.Oidc.On() {
			if page, err = s.newPage(surface, own); err != nil {
				l.Close()
				return nil, fmt.Errorf("auth.oidc, the %s listener's sign-in: %w", surfaceName(surface), err)
			}
		}
		s.mountSso(surface, page, own, h)
	}
	if surface == SurfaceTenant {
		if s.exports != nil {
			h.Handle("/exports/recording.mp4", s.exports)
		} else {
			// Keep the disabled endpoint absent even when the console's
			// SPA fallback would answer unknown paths with index.html.
			h.Handle("/exports/recording.mp4", http.NotFoundHandler())
		}
		// The console (§40.4), when it was built into this binary: at the
		// root of the tenant API's listener, which is the one origin a
		// browser then needs to be told about. The page routes by its
		// hash, so `/` is every route it has, and the patterns above win
		// over it by being longer.
		h.Handle("/", console.Handler())
	}

	srv := newHttpServer(h)
	if tlsCfg != nil {
		srv.TLSConfig = tlsCfg
	}

	log.From(ctx).InfoContext(ctx, "http", slog.String("addr", l.Addr().String()))

	return []serve.Http{{Server: srv, On: []net.Listener{l}}}, nil
}

// newHttpServer is a surface's HTTP listener's server. The header timeout is
// the other HTTP listeners' (a node's data plane, a relay, a satellite): a
// connection that sends its headers a byte at a time is not held for good.
func newHttpServer(h http.Handler) *http.Server {
	return &http.Server{Handler: fromBrowsers(h), ReadHeaderTimeout: 30 * time.Second}
}

// HttpAddr is where a surface's HTTP listener is bound, or "" when it is
// not (yet).
func (s *Server) HttpAddr(surface Surface) string {
	s.httpMu.Lock()
	defer s.httpMu.Unlock()

	return s.httpAddrs[surface]
}

// defaultHttpAddr is the HTTP listener beside an API address.
func defaultHttpAddr(apiAddr string) string {
	host, port, err := net.SplitHostPort(apiAddr)
	if err != nil {
		return ":7402"
	}
	n, _ := strconv.Atoi(port)
	if n == 0 {
		// A test's ephemeral port: the HTTP listener takes one too.
		return net.JoinHostPort(host, "0")
	}

	return net.JoinHostPort(host, strconv.Itoa(n+2))
}

// ListenAddr is where a surface listens: the configuration, or the
// defaults of §34.1 (7400 for the tenant API on every interface, 7401 for
// the cluster API on localhost). The cluster API is internal (§33.7): a
// deployment whose nodes are on other machines names an internal
// interface in `cluster.addr`, and nothing else opens it to the world.
func (c Config) ListenAddr(surface Surface, all bool) string {
	switch surface {
	case SurfaceCluster:
		if c.Cluster.Addr != "" {
			return c.Cluster.Addr
		}

		return "127.0.0.1:7401"
	default:
		if c.Server.Addr != "" {
			return c.Server.Addr
		}

		return ":7400"
	}
}

// Hostnames are what the CP certificate should carry: the machine's names
// and addresses, and what the operator configured.
func Hostnames(extra []string) (dns []string, ips []net.IP) {
	dns = append(dns, "localhost")
	if h, err := os.Hostname(); err == nil && h != "" {
		dns = append(dns, strings.ToLower(h))
	}
	// An address among the names is an IP SAN; a verifier never matches an
	// IP against a DNS name.
	for _, v := range extra {
		if ip := net.ParseIP(strings.TrimSpace(v)); ip != nil {
			ips = append(ips, ip)
		} else if v != "" {
			dns = append(dns, strings.ToLower(v))
		}
	}
	ips = append(ips, net.ParseIP("127.0.0.1"), net.ParseIP("::1"))
	if addrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && !n.IP.IsLinkLocalUnicast() {
				ips = append(ips, n.IP)
			}
		}
	}

	return dns, ips
}
