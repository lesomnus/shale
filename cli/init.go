package cli

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/flg"
	"github.com/lesomnus/z"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/ent/signingkey"
	"github.com/lesomnus/shale/internal/identity"
	"github.com/lesomnus/shale/internal/k8s"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/server/core"
)

// NewCmdInit is `shale init` (§33.4): the CA, the CP certificate, the
// signing key under the KEK, and the cluster tenant's rows. Nobody is made:
// people and tenants are roster's, made there by its operator and the
// tenants' administrators, and a person's rows here follow their first
// sign-in (§33.1).
//
// It exists because there is nowhere else it could happen. A tenant is not
// put up from inside one, so the first row of a deployment cannot arrive
// over the API. Running it twice is refused: an init that quietly did
// nothing is one somebody runs against the wrong deployment and believes.
// Running it again after it failed finishes it.
func NewCmdInit(c *cmd.Config) *xli.Command {
	return &xli.Command{
		Name:  "init",
		Brief: "create the cluster: CA, CP certificate, signing key, the cluster tenant's rows",

		Flags: flg.Flags{
			&flg.String{Name: "dev", Brief: "development mode: everything under this directory"},
			&flg.Switch{Name: "if-needed", Brief: "do nothing when already initialized, instead of refusing"},
			&flg.String{Name: "k8s-secret", Brief: "inside a cluster: put the KEK, CA, and CP certificate into this Secret (§34.5)"},
		},

		Handler: xli.OnRun(func(ctx context.Context, self *xli.Command, next xli.Next) error {
			if v, ok := flg.Find[string](self, "dev"); ok && v != "" {
				ApplyDev(c, v)
			}
			ifNeeded, _ := flg.Find[bool](self, "if-needed")
			secret := flagOr(self, "k8s-secret", "")
			if secret != "" {
				// The Secret is the state directory of every CP pod (§34.5):
				// its presence is what "initialized" means here.
				k, ok := inCluster()
				if !ok {
					return errors.New("--k8s-secret: not inside a cluster (no service account)")
				}
				state, exists, err := k.Secret(ctx, secret)
				if err != nil {
					return err
				}
				if exists && !ifNeeded {
					return fmt.Errorf("secret %s/%s already exists", k.Namespace(), secret)
				}
				// The state directory is scratch here: what a failed run
				// (the database not up yet) left behind is not state.
				if err := os.RemoveAll(c.StateDir("control")); err != nil {
					return err
				}
				if exists {
					// The database may still lack the signing key: it was
					// lost, or is another one.
					self.Printf("already initialized: secret %s/%s\n", k.Namespace(), secret)
					if err := unpack(c.StateDir("control"), state); err != nil {
						return fmt.Errorf("secret %s/%s: %w", k.Namespace(), secret, err)
					}

					return initialize(ctx, c, self, true)
				}
			}

			if err := initialize(ctx, c, self, ifNeeded); err != nil {
				return err
			}
			if secret == "" {
				return nil
			}
			k, _ := inCluster()
			dir := c.StateDir("control")
			files := map[string][]byte{}
			for _, name := range controlFiles {
				b, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					return err
				}
				files[name] = b
			}
			if err := k.CreateSecret(ctx, secret, files); err != nil {
				return err
			}
			self.Printf("\nsecret %s/%s holds the KEK, the CA, and the CP certificate; mount it at %s in every CP pod\n", k.Namespace(), secret, dir)

			return nil
		}),
	}
}

// unpack puts the Secret's files where a CP pod has them mounted, all of
// them or none: a Secret is never written over, so what it lacks cannot be
// made up here.
func unpack(dir string, files map[string][]byte) error {
	for _, name := range controlFiles {
		if len(files[name]) == 0 {
			return fmt.Errorf("has no %s; it is not one `shale init` made whole", name)
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for _, name := range controlFiles {
		if err := os.WriteFile(filepath.Join(dir, name), files[name], 0o600); err != nil {
			return err
		}
	}

	return nil
}

// inCluster is the API server as this pod; a test answers its own.
var inCluster = k8s.InCluster

// clusterTenant is the alias of the cluster operators' tenant.
func clusterTenant(c *cmd.Config) string {
	if c.Control.ClusterTenant == "" {
		return "cluster"
	}

	return c.Control.ClusterTenant
}

// Init does the work of `shale init`, writing what it made to `out`. A
// deployment that is complete is refused.
func Init(ctx context.Context, c *cmd.Config, out io.Writer) error {
	return initialize(ctx, c, out, false)
}

// controlFiles is what init keeps in the state directory (§34.3).
var controlFiles = []string{cmd.CaKeyFile, cmd.CaCertFile, cmd.CpKeyFile, cmd.CpCertFile, core.KekFile}

// initialize makes what the deployment lacks of a CA, a CP certificate, a
// KEK and a signing key, so that one that failed on its way is finished by
// running it again. Nothing is written before the configuration is one the
// control plane starts with, its database answers and roster has not
// refused it; the KEK is the last file, and the signing key follows it into
// the database. With all of it there, it is said under `ifNeeded` and
// refused otherwise.
func initialize(ctx context.Context, c *cmd.Config, out io.Writer, ifNeeded bool) error {
	clusterAlias := clusterTenant(c)
	dir := c.StateDir("control")

	// A SQLite database is a file in it.
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	s, err := cmd.Build(ctx, *c)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.Db.PingContext(ctx); err != nil {
		return fmt.Errorf("the database does not answer, and no key or certificate was made: %w", err)
	}

	var had, lacks []string
	for _, name := range controlFiles {
		_, err := os.Stat(filepath.Join(dir, name))
		switch {
		case err == nil:
			had = append(had, name)
		case errors.Is(err, os.ErrNotExist):
			lacks = append(lacks, name)
		default:
			return err
		}
	}
	if slices.Contains(had, core.KekFile) && s.CA == nil {
		// The KEK came after the CA, so this was a deployment that had one,
		// and its hosts trust that one.
		return fmt.Errorf("%s has a KEK and no CA (%s, %s): put them back from a backup; a new CA would be one no host trusts", dir, cmd.CaCertFile, cmd.CaKeyFile)
	}
	if len(lacks) == 0 {
		// Asked of the schema as it is: a database this build has yet to
		// migrate is not migrated for the question.
		if ok, err := signs(ctx, s, s.Kek); err != nil {
			return err
		} else if ok {
			if ifNeeded {
				fmt.Fprintf(out, "already initialized: %s\n", dir)
				return nil
			}

			return fmt.Errorf("%s: already initialized", dir)
		}
	}
	if err := Migrate(ctx, s); err != nil {
		return err
	}

	// Nothing is made at roster: its operator made the tenants and the
	// people, and Shale's rows follow the first sign-in. Asking now says
	// early whether the key works. A roster that does not answer yet is said
	// and is not a failure, since nothing made here depends on it, and the
	// control plane waits for it when it starts (cmd.Server.Prepare); one
	// that refuses would refuse that too.
	alias := clusterAlias
	if s.Operators != nil {
		alias = s.Operators.TenantAlias()
	}
	ct, err := s.ProvisionTenant(ctx, alias)
	if err != nil && !errors.Is(err, identity.ErrNoTenant) {
		if !cmd.RosterAway(err) {
			return fmt.Errorf("roster at %s, asked for @%s, and no key or certificate was made: %w", c.Auth.Roster.Addr, alias, err)
		}
		fmt.Fprintf(out, "warning     roster at %s did not answer for @%s: %v\n            `shale serve` waits for it before it serves; check auth.roster if it is up\n", c.Auth.Roster.Addr, alias, err)
	}
	if s.Operators != nil && err == nil {
		// Whether the operators' tenant is one the key serves, which is the
		// question about the key that can be asked before anybody signs in.
		if oerr := s.Operators.Check(ctx); oerr != nil {
			fmt.Fprintf(out, "warning     the operators' tenant @%s: %v\n            nobody is an operator until roster answers for it\n", s.Operators.TenantAlias(), oerr)
		}
	}

	ca, err := makeFiles(dir, c, s.CA, lacks)
	if err != nil {
		return err
	}

	// The first signing key (§33.3).
	kek, err := core.LoadKek(dir)
	if err != nil {
		return err
	}
	ok, err := signs(ctx, s, kek)
	if err != nil {
		if !slices.Contains(lacks, core.KekFile) {
			return err
		}
		fmt.Fprintf(out, "warning     the database is one of a deployment before this one: %v\n            what else was sealed under its KEK does not open here\n", err)
	}
	if !ok {
		if _, err := core.NewKeys(kek, s.Ungated, nil).Create(ctx, s.Ungated, true); err != nil {
			return err
		}
		lacks = append(lacks, "signing key")
	}
	sk, err := s.Ent.SigningKey.Query().Where(signingkey.StateEQ(signing)).First(ctx)
	if err != nil {
		return err
	}

	if len(had) > 0 {
		fmt.Fprintf(out, "resumed     an init that did not finish; made what was missing: %s\n", strings.Join(lacks, ", "))
	}
	fmt.Fprintf(out, "state       %s\n", dir)
	fmt.Fprintf(out, "ca          %s\n", pki.Fingerprint(ca.Cert))
	fmt.Fprintf(out, "signing key %s\n", sk.Alias)
	if served, terr := s.Identity.Tenants(ctx); terr != nil {
		fmt.Fprintf(out, "people      at roster %s, which did not say which tenants this deployment serves: %v", c.Auth.Roster.Addr, terr)
	} else {
		fmt.Fprintf(out, "people      at roster %s: the tenants this deployment serves are", c.Auth.Roster.Addr)
		for _, v := range slices.Sorted(slices.Values(served)) {
			fmt.Fprintf(out, " @%s", v)
		}
	}
	switch {
	case s.Operators != nil:
		fmt.Fprintf(out, "\n            operators are the people of @%s bound a role of Shale's at roster naming %s; as much of it as somebody looks after, in their own tenant", s.Operators.TenantAlias(), identity.Everything)
	case err != nil:
		fmt.Fprintf(out, "\n            @%s has no key here yet, so there are no cluster operators until it does", clusterAlias)
	default:
		fmt.Fprintf(out, "\n            @%s is %s", clusterAlias, ct)
	}
	fmt.Fprintf(out, "\n            nobody was made at roster; a person gets their rows here the first time they sign in\n")
	if c.IsDev() {
		fmt.Fprintf(out, "\ndevelopment mode: call as @tenant/alias, a person roster has, on the tenant API, and as one of @%s on the cluster API\n", clusterAlias)
	}

	return nil
}

const signing = int32(api.SigningKeyState_SIGNING_KEY_STATE_SIGNING)

// signs says whether the database has a key to sign tokens with, sealed
// under kek. One sealed under another is an error: tokens cannot be signed
// with it, and what else that KEK sealed is lost with it.
func signs(ctx context.Context, s *cmd.Server, kek core.Kek) (bool, error) {
	// The columns by name, since the table can be an older build's.
	vs, err := s.Ent.SigningKey.Query().Where(signingkey.StateEQ(signing)).Select(signingkey.FieldAlias, signingkey.FieldPrivateKey).All(ctx)
	if err != nil {
		if perr := s.Db.PingContext(ctx); perr != nil {
			return false, perr
		}

		return false, nil // No table yet.
	}
	for _, v := range vs {
		if _, err := kek.Unwrap(v.PrivateKey); err != nil {
			return false, fmt.Errorf("signing key %s in the database is sealed under another KEK than %s: %w", v.Alias, core.KekFile, err)
		}
	}

	return len(vs) > 0, nil
}

// makeFiles makes the files of controlFiles that `lacks` names, each in one
// step and the KEK last: a CA is there once its certificate is, and one
// that is there is kept.
func makeFiles(dir string, c *cmd.Config, ca *pki.CA, lacks []string) (*pki.CA, error) {
	write := func(name string, b []byte, mode os.FileMode) error {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p+".new", b, mode); err != nil {
			return err
		}

		return os.Rename(p+".new", p)
	}
	now := time.Now()
	reissue := slices.Contains(lacks, cmd.CpCertFile) || slices.Contains(lacks, cmd.CpKeyFile)

	// The CA and the CP's own certificate (§33.5).
	if ca == nil {
		v, err := pki.NewCA("shale-ca", now)
		if err != nil {
			return nil, err
		}
		kb, err := pki.EncodeKey(v.Key)
		if err != nil {
			return nil, err
		}
		if err := write(cmd.CaKeyFile, kb, 0o600); err != nil {
			return nil, err
		}
		if err := write(cmd.CaCertFile, pki.EncodeCerts(v.Cert), 0o644); err != nil {
			return nil, err
		}
		ca, reissue = v, true
	}
	if reissue {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, err
		}
		dns, ips := cmd.Hostnames(c.Control.Names)
		cert, err := ca.IssueServer(&key.PublicKey, pki.CpName, pki.Names{DNS: dns, IPs: ips}, pki.CpLifetime, now)
		if err != nil {
			return nil, err
		}
		kb, err := pki.EncodeKey(key)
		if err != nil {
			return nil, err
		}
		if err := write(cmd.CpKeyFile, kb, 0o600); err != nil {
			return nil, err
		}
		if err := write(cmd.CpCertFile, pki.EncodeCerts(cert, ca.Cert), 0o644); err != nil {
			return nil, err
		}
	}
	if slices.Contains(lacks, core.KekFile) {
		if _, err := core.NewKek(dir); err != nil {
			return nil, err
		}
	}

	return ca, nil
}

func flagOr(self *xli.Command, name, def string) string {
	v, ok := flg.Find[string](self, name)
	if !ok || v == "" {
		return def
	}

	return v
}

// ApplyDev turns a configuration into development mode (§34.7): everything
// under one directory, SQLite, an in-memory broker, plaintext, the local
// node, relay and satellite adopted automatically.
//
// It is what `--dev` does, by hand once the configuration is read rather
// than bound to a field as `--cp` is (§34.1): it fills many fields, most
// only where they are empty and the rest regardless.
func ApplyDev(c *cmd.Config, dir string) {
	abs, err := filepath.Abs(dir)
	if err == nil {
		dir = abs
	}
	c.Dev = dir
	if c.State == "" {
		c.State = dir
	}
	if c.Db.Driver == "" || c.Db.Dsn == "" {
		c.Db.Driver = "sqlite3"
		c.Db.Dsn = "file:" + filepath.Join(dir, "control", "shale.db") + "?_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	}
	c.Db.Migrate = true
	if c.Watch.Broker == "" {
		c.Watch.Broker = "memory"
	}
	c.Control.AutoAdopt = true
	// The addresses of §34.7's single machine, on loopback: payday's own
	// defaults (50051, 8080) would otherwise stand, and the CLI's defaults
	// below would dial the wrong ports.
	if c.Server.Addr == "" || c.Server.Addr == ":50051" {
		c.Server.Addr = "127.0.0.1:7400"
	}
	if c.Server.Http.Addr == "" || c.Server.Http.Addr == ":8080" {
		c.Server.Http.Addr = "127.0.0.1:7402"
	}
	if c.Cluster.Http.Addr == "" || c.Cluster.Http.Addr == ":8080" {
		c.Cluster.Http.Addr = "127.0.0.1:7403"
	}
	// A browser (§40.4). The console is served at the root of the tenant
	// API's HTTP listener, so both listeners have to answer what a page can
	// speak, and each has to name the origins a page calls it from: the
	// console's own origin for the cluster listener, since 7403 is a
	// different origin than 7402, and vite's dev server for both, which is
	// where the console itself is worked on. Production writes these down;
	// development mode is already plaintext on loopback, and a console that
	// loads and then cannot call anything is not a mode worth having.
	c.Server.Http.AllowWeb = true
	c.Cluster.Http.AllowWeb = true
	if len(c.Server.Http.Origins) == 0 {
		c.Server.Http.Origins = devOrigins(c.Server.Http.Addr)
	}
	if len(c.Cluster.Http.Origins) == 0 {
		c.Cluster.Http.Origins = devOrigins(c.Server.Http.Addr)
	}
	if len(c.Storage.Sinks) == 0 {
		c.Storage.Sinks = []cmd.SinkConfig{{Path: filepath.Join(dir, "sink")}}
	}
	if c.Client.Addr == "" {
		c.Client.Addr = "http://127.0.0.1:7400"
	}
	if c.Client.ClusterAddr == "" {
		c.Client.ClusterAddr = "http://127.0.0.1:7401"
	}
	os.MkdirAll(filepath.Join(dir, "control"), 0o700)
}

// devConsolePort is where `npm run dev` serves the console (vite's default).
const devConsolePort = "5173"

// devOrigins are the origins a page reaches a development listener from,
// given the address the console is served on: that address by either
// spelling of loopback, since a browser tells `localhost` and `127.0.0.1`
// apart, and vite's dev server beside it. A host named in the address that
// is neither is kept as well, for a development mode reached over a LAN.
func devOrigins(addr string) []string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil
	}
	hosts := []string{"127.0.0.1", "localhost"}
	if host != "" && host != "0.0.0.0" && host != "::" && !slices.Contains(hosts, host) {
		hosts = append(hosts, host)
	}
	out := make([]string, 0, 2*len(hosts))
	for _, h := range hosts {
		out = append(out, "http://"+net.JoinHostPort(h, port), "http://"+net.JoinHostPort(h, devConsolePort))
	}

	return out
}

var errNotInit = errors.New("not initialized: run `shale init`")

// initialized refuses to serve a deployment `shale init` did not finish: it
// would adopt hosts and answer every allocation with an error.
func initialized(ctx context.Context, s *cmd.Server) error {
	if s.Kek == nil || s.CA == nil {
		return errNotInit
	}
	if err := s.Deps.Keys.Ready(ctx); err != nil {
		return fmt.Errorf("this deployment cannot sign tokens, so nothing could be recorded or viewed: %w", err)
	}

	return nil
}

var _ = z.Ptr[int]
