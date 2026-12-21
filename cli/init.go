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
	"time"

	"github.com/lesomnus/xli"
	"github.com/lesomnus/xli/flg"
	"github.com/lesomnus/z"

	"github.com/lesomnus/shale/cmd"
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
				exists, err := k.SecretExists(ctx, secret)
				if err != nil {
					return err
				}
				if exists {
					if ifNeeded {
						self.Printf("already initialized: secret %s/%s\n", k.Namespace(), secret)
						return nil
					}

					return fmt.Errorf("secret %s/%s already exists", k.Namespace(), secret)
				}
				// The state directory is scratch here: what a failed run
				// (the database not up yet) left behind is not state.
				if err := os.RemoveAll(c.StateDir("control")); err != nil {
					return err
				}
			} else if ifNeeded {
				if _, err := os.Stat(filepath.Join(c.StateDir("control"), "kek")); err == nil {
					self.Printf("already initialized: %s\n", c.StateDir("control"))
					return nil
				}
			}

			if err := Init(ctx, c, self); err != nil {
				return err
			}
			if secret == "" {
				return nil
			}
			k, _ := inCluster()
			dir := c.StateDir("control")
			files := map[string][]byte{}
			for _, name := range []string{"kek", cmd.CaCertFile, cmd.CaKeyFile, cmd.CpCertFile, cmd.CpKeyFile} {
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

// inCluster is the API server as this pod; a test answers its own.
var inCluster = k8s.InCluster

// clusterTenant is the alias of the cluster operators' tenant.
func clusterTenant(c *cmd.Config) string {
	if c.Control.ClusterTenant == "" {
		return "cluster"
	}

	return c.Control.ClusterTenant
}

// Init does the work of `shale init`, writing what it made to `out`.
func Init(ctx context.Context, c *cmd.Config, out io.Writer) error {
	clusterAlias := clusterTenant(c)

	dir := c.StateDir("control")
	if _, err := os.Stat(filepath.Join(dir, "kek")); err == nil {
		return fmt.Errorf("%s: already initialized", dir)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	now := time.Now()

	// The CA and the CP's own certificate (§33.5).
	ca, err := pki.NewCA("shale-ca", now)
	if err != nil {
		return err
	}
	if err := ca.Save(filepath.Join(dir, cmd.CaCertFile), filepath.Join(dir, cmd.CaKeyFile)); err != nil {
		return err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	dns, ips := cmd.Hostnames(c.Control.Names)
	cert, err := ca.IssueServer(&key.PublicKey, pki.CpName, pki.Names{DNS: dns, IPs: ips}, pki.CpLifetime, now)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, cmd.CpCertFile), pki.EncodeCerts(cert, ca.Cert), 0o644); err != nil {
		return err
	}
	kb, err := pki.EncodeKey(key)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, cmd.CpKeyFile), kb, 0o600); err != nil {
		return err
	}
	if _, err := core.NewKek(dir); err != nil {
		return err
	}

	// The rows, through the server the wall was never installed on.
	s, err := cmd.Build(ctx, *c)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := Migrate(ctx, s); err != nil {
		return err
	}

	// Nothing is made at roster: its operator made the tenants and the
	// people, and Shale's rows follow the first sign-in. Asking now only
	// says early whether the key works, so a roster that does not answer
	// yet is said and is not a failure: the CA, the KEK and the CP
	// certificate do not depend on it.
	alias := clusterAlias
	if s.Operators != nil {
		alias = s.Operators.TenantAlias()
	}
	ct, err := s.ProvisionTenant(ctx, alias)
	if err != nil && !errors.Is(err, identity.ErrNoTenant) {
		fmt.Fprintf(out, "warning     roster at %s did not answer for @%s: %v\n            the rows follow the first sign-in; check auth.roster before anybody signs in\n", c.Auth.Roster.Addr, alias, err)
	}
	if s.Operators != nil && err == nil {
		// Whether the operators' tenant is one the key serves, which is the
		// question about the key that can be asked before anybody signs in.
		if oerr := s.Operators.Check(ctx); oerr != nil {
			fmt.Fprintf(out, "warning     the operators' tenant @%s: %v\n            nobody is an operator until roster answers for it\n", s.Operators.TenantAlias(), oerr)
		}
	}

	// The first signing key (§33.3).
	kek := s.Kek
	if kek == nil {
		kek, err = core.LoadKek(dir)
		if err != nil {
			return err
		}
	}
	keys := core.NewKeys(kek, s.Ungated, nil)
	sk, serr := keys.Create(ctx, s.Ungated, true)
	if serr != nil {
		return serr
	}

	fmt.Fprintf(out, "state       %s\n", dir)
	fmt.Fprintf(out, "ca          %s\n", pki.Fingerprint(ca.Cert))
	fmt.Fprintf(out, "signing key %s\n", sk.GetAlias())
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

var _ = z.Ptr[int]
