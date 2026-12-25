// Package cli is this app's command line, and what only a process does.
//
// `cmd` is the wiring both entry points share; this package is everything on
// the other side of that: parsing arguments, the database engines a process
// opens, and the commands of §32.
package cli

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/cfg"
	"github.com/lesomnus/xli/flg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/lesomnus/payday/auth"
	"github.com/lesomnus/payday/pdcmd"
	"github.com/lesomnus/payday/rename"
	"github.com/lesomnus/payday/valid"

	"github.com/lesomnus/shale/cmd"
	entmigrate "github.com/lesomnus/shale/internal/ent/migrate"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/server/core"
	"github.com/lesomnus/shale/server/pd"
)

// protoPackage is the proto package this app's entities are declared in,
// which is what tells its command tree apart from roster's in one process.
const protoPackage = "shale"

// Cmd is this app's own command line: what payday supplies, what the app
// has of its own, and the generated verbs of every entity (§32).
//
// The configuration is read on the root, so it has been read whichever
// command runs (`version` aside, below): a file, then the environment over
// the top of it, then the flags bound to its fields over both, whichever
// command of the line they belong to (§34.1), into `c`. What `c` holds when
// the loader is made is the defaults, and every load starts from them. The
// loader is here rather than in `cmd` because a file and an environment
// are a process's; the sandbox writes its `Config` out whole.
func Cmd(c *cmd.Config) *xli.Command {
	l := cfg.New(cmd.Name, c)

	// `version` needs no configuration, and is what somebody runs to ask a
	// deployment whose configuration is wrong what build it is.
	version := pdcmd.NewCmdVersion()

	root := &xli.Command{
		Name:  cmd.Name,
		Brief: "a loss-tolerant lamina store for CCTV",

		Flags: flg.Flags{
			cfg.ConfigFlag(),
			cfg.Bind(l, &c.Client.As, &flg.String{Name: "as", Brief: "call as @tenant/alias with the plain header (development)"}),
			cfg.Bind(l, &c.Client.Addr, &flg.String{Name: "addr", Brief: "the tenant API address"}),
			cfg.Bind(l, &c.Client.ClusterAddr, &flg.String{Name: "cluster-addr", Brief: "the cluster API address"}),
			&flg.String{Name: "dev", Brief: "development mode: the directory `serve all --dev` runs in"},
		},

		Commands: []*xli.Command{
			version,
			cfg.NewCmdConfig(l),
			NewCmdInit(c),
			NewCmdServe(c, l),
			NewCmdLogin(c),
			pdcmd.NewCmdLogout(terminalOf(c)),
			NewCmdLive(c),
			NewCmdCamera(),
		},

		Handler: xli.Chain(cfg.Load(l, version), applyClientFlags(c), xli.RequireSubcommand()),
	}

	// Two trees, one per surface (§32): the generated verbs of the cluster's
	// entities reach the cluster API, the rest the tenant API. Built for
	// this app's own package by name, since roster's entities are in the
	// process too (§33.1) and a tree of everything would have two `holder`
	// commands pointed at two different servers.
	t := treeOf(&connector{c: c, cluster: false})
	for g := range clusterGroups {
		t.Drop(g)
	}
	for g := range unserved {
		t.Drop(g)
	}
	addCustom(t, c, false)
	addCameraControlCommands(t, c)
	addCameraPresetCommands(t, c)
	addLaminaCommands(t, c)
	addSetCommands(t, c)
	addStateCommands(t, c, false)
	addProducerCommands(t, c, l)
	root.Commands = append(root.Commands, t.Commands()...)

	t = treeOf(&connector{c: c, cluster: true})
	for g := range tenantGroups {
		t.Drop(g)
	}
	for g := range unserved {
		t.Drop(g)
	}
	addCustom(t, c, true)
	addStateCommands(t, c, true)
	addIndexCommands(t, c)
	root.Commands = append(root.Commands, t.Commands()...)

	return root
}

// treeOf is the generated verbs of this app's entities over one surface. All
// it can fail for is options no command line could be built with, and none are
// given, so an error is a mistake in this code.
func treeOf(to pdcmd.Connector) *pdcmd.Tree {
	t, err := pdcmd.NewIn(to, protoPackage)
	if err != nil {
		panic(err)
	}

	return t
}

// applyClientFlags applies what the root's flags say that the load does
// not: the flags bound to a field were read with the configuration.
func applyClientFlags(c *cmd.Config) xli.Handler {
	return xli.OnRunPass(func(ctx context.Context, self *xli.Command, next xli.Next) error {
		// Not bound: ApplyDev fills many fields, most only where they are empty.
		if v, ok := flg.Find[string](self, "dev"); ok && v != "" {
			ApplyDev(c, v)
		}

		return next(ctx)
	})
}

// Migrate brings the database into the shape this app's schema says.
//
// What an earlier build made under other names is taken to the names this
// one declares first (payday's `rename`): the columns, with what they
// hold, the members of the messages columns hold, and then the indexes. A
// migration finds a column by its name, and one it does not find it adds
// again, empty, beside the old one, which it leaves: ent's migration drops
// no column. A message a column holds is kept by its members' names, and
// one under a name this build does not write is read as not there. A
// migration finds an index by its name too, and one it does not find it
// makes again from every row, beside the old one, which it leaves: ent's
// migration drops no index. Found under its name, an index whose columns
// changed is made again where it stands.
//
// Processes sharing one PostgreSQL database take turns (lockMigration): the
// one that waited finds the schema done and changes nothing.
func Migrate(ctx context.Context, s *cmd.Server) error {
	unlock, err := lockMigration(ctx, s.Db, s.Dialect)
	if err != nil {
		return err
	}
	defer unlock()

	// And the store says which payday migrated it, which `serve` asks where
	// `db.migrate` is off.
	return valid.Migrate(ctx, s.Db, s.Dialect, pd.App, func(ctx context.Context) error { return migrate(ctx, s) })
}

// migrate is what [Migrate] does to the tables.
func migrate(ctx context.Context, s *cmd.Server) error {
	if err := rename.Columns(ctx, s.Db, s.Dialect, slices.Concat(pd.ColumnRenames, renamed)); err != nil {
		return err
	}
	if err := rename.Members(ctx, s.Db, s.Dialect, renamedMembers); err != nil {
		return err
	}
	if err := rename.Indexes(ctx, s.Db, s.Dialect, slices.Concat(pd.IndexRenames, moved)); err != nil {
		return err
	}

	return entmigrate.NewSchema(s.Drv).Create(ctx)
}

// renamed are the columns of two changes to how a field that holds a
// moment is named (payday's docs/guide/schema.md, "A field that holds a
// moment"), under the names an earlier build made them by: those #358
// named for their event in the past tense, and those #360, which held a
// moment under a name not `date_`, named `date_` and their event. Without
// them each would be added again, empty, beside the old one, and every
// certificate, attempt and delegation an earlier build wrote would read as
// having no end, a delegation as without its recordings' bounds, and a
// camera job as holding no lease; on SQLite the two whose index names them
// would have their tables made again without the old column, and what it
// held would be gone. docs/09-operations.md §32.6 and §32.7 give the
// statements that take them back, and a test holds the page to this list.
var renamed = []rename.Column{
	{Table: "attempt", From: "date_expires", To: "date_expired"},
	{Table: "cameraworker", From: "date_cert_expires", To: "date_cert_expired"},
	{Table: "certificateauthority", From: "date_expires", To: "date_expired"},
	{Table: "delegation", From: "date_ends", To: "date_ended"},
	{Table: "node", From: "date_cert_expires", To: "date_cert_expired"},
	{Table: "producer", From: "date_cert_expires", To: "date_cert_expired"},
	{Table: "reader", From: "date_cert_expires", To: "date_cert_expired"},
	{Table: "relay", From: "date_cert_expires", To: "date_cert_expired"},
	{Table: "satellite", From: "date_cert_expires", To: "date_cert_expired"},
	// #360
	{Table: "camerajob", From: "lease_expires", To: "date_lease_expired"},
	{Table: "delegation", From: "recordings_from", To: "date_recordings_from"},
	{Table: "delegation", From: "recordings_to", To: "date_recordings_to"},
}

// renamedMembers are the members of the messages columns hold, as
// protobuf JSON by name, that #358 and #360 renamed, under the names an
// earlier build wrote them by. Without them every row written before
// would read as without them, and nothing would fail: a device's
// probation would be forgotten and its cool-down never end, a camera's
// factory TLS plan and transport candidates would read as expired, and
// the camera part's applications, observations and provisioning runs as
// without the moments their checks compare. A test holds each path to the
// column's message.
var renamedMembers = []rename.Member{
	{Table: "cameradevice", Column: "factory_tls", Path: []string{"plan"}, From: "dateExpires", To: "dateExpired"},
	{Table: "cameradevice", Column: "transport", Path: []string{"candidates"}, From: "dateExpires", To: "dateExpired"},
	{Table: "cameradevice", Column: "transport", Path: []string{"candidates", "grant"}, From: "dateExpires", To: "dateExpired"},
	{Table: "device", Column: "quarantine", From: "dateCooldownEnds", To: "dateCooldownEnded"},
	{Table: "device", Column: "quarantine", From: "dateProbationEnds", To: "dateProbationEnded"},
	// #360
	{Table: "camerabinding", Column: "applied_application", From: "drainCutoff", To: "dateDrainCutoff"},
	{Table: "camerabinding", Column: "applied_application", From: "drainDeadline", To: "dateDrainDeadline"},
	{Table: "camerabinding", Column: "applied_application", Path: []string{"media"}, From: "firstMediaAt", To: "dateFirstMedia"},
	{Table: "camerabinding", Column: "applied_application", Path: []string{"media"}, From: "lastMediaAt", To: "dateLastMedia"},
	{Table: "camerabinding", Column: "previous_applications", From: "drainCutoff", To: "dateDrainCutoff"},
	{Table: "camerabinding", Column: "previous_applications", From: "drainDeadline", To: "dateDrainDeadline"},
	{Table: "camerabinding", Column: "previous_applications", Path: []string{"media"}, From: "firstMediaAt", To: "dateFirstMedia"},
	{Table: "camerabinding", Column: "previous_applications", Path: []string{"media"}, From: "lastMediaAt", To: "dateLastMedia"},
	{Table: "camerabinding", Column: "starting_application", From: "drainCutoff", To: "dateDrainCutoff"},
	{Table: "camerabinding", Column: "starting_application", From: "drainDeadline", To: "dateDrainDeadline"},
	{Table: "camerabinding", Column: "starting_application", Path: []string{"media"}, From: "firstMediaAt", To: "dateFirstMedia"},
	{Table: "camerabinding", Column: "starting_application", Path: []string{"media"}, From: "lastMediaAt", To: "dateLastMedia"},
	{Table: "camerabinding", Column: "observed", From: "liveFirstFrameAt", To: "dateLiveFirstFrame"},
	{Table: "camerabinding", Column: "observed", From: "liveLastFrameAt", To: "dateLiveLastFrame"},
	{Table: "camerabinding", Column: "observed", Path: []string{"verified"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress"}, From: "createdAt", To: "dateCreated"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress"}, From: "updatedAt", To: "dateUpdated"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "binding"}, From: "committedAt", To: "dateCommitted"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "binding"}, From: "deployedAt", To: "dateDeployed"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "events", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "inspection", "current"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "verified"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "deploymentProfile", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "inspection", "capabilities", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "inspection", "capabilities", "profiles", "items", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "inspection", "current", "profiles", "items", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "inspection", "device", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "plan", "after", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "plan", "before", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "request", "device", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "verified", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerabinding", Column: "observed", Path: []string{"progress", "verified", "profile", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", From: "liveFirstFrameAt", To: "dateLiveFirstFrame"},
	{Table: "camerajob", Column: "observed", From: "liveLastFrameAt", To: "dateLiveLastFrame"},
	{Table: "camerajob", Column: "observed", Path: []string{"verified"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress"}, From: "createdAt", To: "dateCreated"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress"}, From: "updatedAt", To: "dateUpdated"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "binding"}, From: "committedAt", To: "dateCommitted"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "binding"}, From: "deployedAt", To: "dateDeployed"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "events", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "inspection", "current"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "verified"}, From: "observedAt", To: "dateObserved"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "deploymentProfile", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "inspection", "capabilities", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "inspection", "capabilities", "profiles", "items", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "inspection", "current", "profiles", "items", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "inspection", "device", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "plan", "after", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "plan", "before", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "request", "device", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "verified", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "camerajob", Column: "observed", Path: []string{"progress", "verified", "profile", "evidence", "items"}, From: "at", To: "dateOccurred"},
	{Table: "cameradevice", Column: "clock", From: "observedAt", To: "dateObserved"},
	{Table: "cameradevice", Column: "endpoints", From: "observedAt", To: "dateObserved"},
	{Table: "cameradevice", Column: "enrollment", From: "observedAt", To: "dateObserved"},
	{Table: "cameradevice", Column: "transport", Path: []string{"candidates", "endpoints"}, From: "observedAt", To: "dateObserved"},
	{Table: "device", Column: "quarantine", From: "date", To: "dateHealthChanged"},
}

// moved are the indexes whose columns changed after payday a36d5d0, under
// the names a build of that payday stored them by. `pd.IndexRenames` names
// each index by its columns in the order the schema declares them, which
// for these is not the order that build wrote: nine declare an edge before
// a field and were stored with every field first, and the lists of what a
// tenant holds page by the tenant first now (payday's docs/migrating.md,
// "An index is in the order it declares"). Without them each would be made
// again beside the old one, which would go on being written on every
// insert and read by nothing.
var moved = []rename.Index{
	{Table: "attempt", From: "attempt_date_created_id", To: "attempt_page"},
	{Table: "attempt", From: "attempt_date_created_lamina_id", To: "attempt_lamina"},
	{Table: "delegation", From: "delegation_date_ends_holder_id", To: "delegation_holder"},
	{Table: "device", From: "device_health_node_id", To: "device_node"},
	{Table: "lamina", From: "lamina_date_created_id", To: "lamina_page"},
	{Table: "lamina", From: "lamina_date_expired_sink_id", To: "lamina_gc"},
	{Table: "lamina", From: "lamina_date_started_set_id", To: "lamina_set_time"},
	{Table: "lamina", From: "lamina_date_started_source_id", To: "lamina_source_time"},
	{Table: "lamina", From: "lamina_lamina_key_sink_id", To: "lamina_location"},
	{Table: "producer", From: "producer_date_created_id", To: "producer_page"},
	{Table: "reader", From: "reader_date_created_id", To: "reader_page"},
	{Table: "set", From: "set_date_created_id", To: "set_page"},
	{Table: "sink", From: "sink_attachment_node_id", To: "sink_node"},
	{Table: "site", From: "site_date_created_id", To: "site_page"},
	{Table: "sitemember", From: "sitemember_date_created_id", To: "sitemember_page"},
	{Table: "source", From: "source_date_created_id", To: "source_page"},
	{Table: "source", From: "source_ordinal_set_id", To: "source_member"},
}

// clusterGroups are the command groups that talk to the cluster API, and
// tenantGroups the ones that talk to the tenant API.
var clusterGroups = map[string]bool{
	"node": true, "relay": true, "satellite": true, "device": true, "sink": true, "signing-key": true,
	"placement-policy": true, "upload-policy": true, "address-policy": true, "tenant": true, "outbox": true,
	"gc": true, "index": true, "ca": true,
}

var tenantGroups = map[string]bool{
	"set": true, "source": true, "lamina": true, "attempt": true, "site": true, "site-member": true,
	"producer": true, "reader": true, "holder": true, "audit": true, "delegation": true,
	"camera-network": true, "camera-device": true, "camera-assignment": true, "camera-binding": true,
	"camera-job": true, "camera-worker": true, "camera-preset": true, "camera-policy": true,
	"camera-credential": true, "camera-credential-version": true, "reach": true,
}

// unserved are the groups of entities neither surface mounts, which a
// command would only be refused at: payday's access record, which this
// deployment does not keep.
var unserved = map[string]bool{"access": true}

// connector dials one surface (§32). It is asked when a command runs, after
// the configuration was read.
type connector struct {
	c       *cmd.Config
	cluster bool
}

func (r *connector) Connect(ctx context.Context) (pdcmd.Conn, func(), error) {
	addr := r.c.Client.Addr
	if r.cluster {
		addr = r.c.Client.ClusterAddr
	}
	if addr == "" {
		if r.cluster {
			addr = "127.0.0.1:7401"
		} else {
			addr = "127.0.0.1:7400"
		}
	}

	conn, err := dial(r.c, addr)
	if err != nil {
		return nil, nil, err
	}

	return conn, func() { conn.Close() }, nil
}

// dial opens a connection as the CLI: plaintext with the plain header when
// the address says http, else TLS against the CP's CA.
func dial(c *cmd.Config, addr string) (*grpc.ClientConn, error) {
	orig := addr
	plain := false
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return nil, err
		}
		plain = u.Scheme == "http"
		addr = u.Host
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		addr = net.JoinHostPort(addr, "7400")
	}

	var opts []grpc.DialOption
	if plain {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		pool, err := caPool(c)
		if err != nil {
			return nil, err
		}
		creds := credentials.NewClientTLSFromCert(pool, "")
		opts = append(opts, grpc.WithTransportCredentials(creds))
	}
	switch {
	case c.Client.As != "":
		opts = append(opts, auth.Inject(auth.PlainProvider(c.Client.As))...)
	case c.Client.Token != "":
		opts = append(opts, auth.Inject(auth.BearerProvider(c.Client.Token))...)
	default:
		if cookie := savedSession(orig); cookie != "" {
			opts = append(opts, auth.Inject(cookieProvider(cookie))...)
		} else if !plain {
			// The login `shale login --sso` kept, whose access token is
			// sent over TLS alone.
			if o := keptLogin(c); o != nil {
				opts = append(opts, o)
			}
		}
	}

	return grpc.NewClient(addr, opts...)
}

// cookieProvider sends a session cookie as the `cookie` metadata the
// session handler reads.
func cookieProvider(cookie string) auth.Provider {
	return auth.ProviderFunc(func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "cookie", cookie)
	})
}

// caPool is the CA the control plane is verified against, alone.
func caPool(c *cmd.Config) (*x509.CertPool, error) {
	b, err := caBundle(c)
	if err != nil {
		return nil, err
	}

	return pki.Pool(b)
}

// peerPool is what a node or a relay is verified against: the same CA and
// the system's roots, since either may serve a certificate from a public
// CA (§33.5).
func peerPool(c *cmd.Config) (*x509.CertPool, error) {
	b, err := caBundle(c)
	if err != nil {
		return nil, err
	}

	return pki.PeerPool(b)
}

func caBundle(c *cmd.Config) ([]byte, error) {
	path := c.Client.CaFile
	if path == "" {
		path = filepath.Join(c.StateDir("control"), cmd.CaCertFile)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("no CA to verify the control plane against; set client.ca_file")
	}

	return b, nil
}

var _ = core.DomNode
