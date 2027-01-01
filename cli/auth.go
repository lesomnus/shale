package cli

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lesomnus/xli"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/lesomnus/roster/authcmd"
	"github.com/lesomnus/roster/signin"
	"github.com/lesomnus/roster/terminal"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/pki"
	"github.com/lesomnus/shale/server/core"
)

// tokenEnv is the variable a call is sent with the token of, over whatever
// sign-in is kept: a script's key (§33.1).
const tokenEnv = "SHALE_TOKEN"

// NewCmdAuth is `shale auth`: signing in, out, and as whom (§33.1), which
// are roster's commands. Shale's is where the deployment is, and who it says
// a credential is.
func NewCmdAuth(c *cmd.Config) *xli.Command {
	v := authcmd.NewCmdAuth(func(context.Context) (*authcmd.Auth, error) { return authOf(c) })
	v.Handler = xli.RequireSubcommand()

	return v
}

// authOf is how this command line is signed in to the deployment it is
// pointed at: the variable, a token kept for it, or a sign-in kept for it. A
// person signs in once for both APIs, at the tenant API's HTTP listener, and
// at the cluster API's where that is the one address given.
func authOf(c *cmd.Config) (*authcmd.Auth, error) {
	a := &authcmd.Auth{Env: tokenEnv}
	// A process with no home, as in many a container, keeps nothing and has
	// the variable.
	if _, err := os.UserConfigDir(); err == nil {
		base, err := webBase(c, clusterOnly(c))
		if err != nil {
			return nil, err
		}
		a, err = authcmd.New(cmd.Name, base, func(v *signin.Config) {
			// A file for each deployment, as a token is kept: being signed in
			// to one is not being signed out of another.
			v.File = fmt.Sprintf("%s-%x.json", strings.TrimSuffix(v.File, ".json"), sha256.Sum256([]byte(base)))
			v.Http = webClient(c)
		})
		if err != nil {
			return nil, err
		}
	}
	a.MethodSets = map[string][]string{"read": core.BasicMethods()}
	a.Who = func(ctx context.Context, cred credentials.PerRPCCredentials) (string, error) {
		conn, err := dialAs(c, apiAddr(c, clusterOnly(c)), cred)
		if err != nil {
			return "", err
		}
		defer conn.Close()
		v, err := api.NewHolderServiceClient(conn).Me(ctx, &api.HolderMeRequest{})
		if err != nil {
			return "", err
		}

		return "@" + v.GetTenant() + "/" + v.GetAlias(), nil
	}

	return a, nil
}

// clusterOnly says whether the cluster API is the one address this command
// line was given.
func clusterOnly(c *cmd.Config) bool {
	return c.Client.Addr == "" && c.Client.Web == "" && (c.Client.ClusterAddr != "" || c.Client.ClusterWeb != "")
}

// dialAs opens a connection whose calls are sent with a person's credential:
// over TLS, or to this machine alone.
func dialAs(c *cmd.Config, addr string, cred credentials.PerRPCCredentials) (*grpc.ClientConn, error) {
	target, plain, err := targetOf(addr)
	if err != nil {
		return nil, err
	}
	if plain {
		if !terminal.Private(&url.URL{Scheme: "http", Host: target}) {
			return nil, fmt.Errorf("%s: a person's credential is sent over https; http is taken for this machine alone", addr)
		}
		cred = onThisMachine{cred}
	}

	return open(c, target, plain, grpc.WithPerRPCCredentials(cred))
}

// onThisMachine is a credential sent in plaintext to a loopback address,
// where nobody is on the way.
type onThisMachine struct{ credentials.PerRPCCredentials }

func (onThisMachine) RequireTransportSecurity() bool { return false }

// apiAddr is the API a surface is reached at, as the CLI is configured.
func apiAddr(c *cmd.Config, cluster bool) string {
	addr, other := c.Client.Addr, "127.0.0.1:7400"
	if cluster {
		addr, other = c.Client.ClusterAddr, "127.0.0.1:7401"
	}
	if addr == "" {
		return other
	}

	return addr
}

// webBase is the HTTP listener of a surface: `client.web` or
// `client.cluster_web` when configured, else the API's host two ports up
// (§34.1): 7402 beside 7400, 7403 beside 7401, and a NodePort 30402 beside
// 30400.
func webBase(c *cmd.Config, cluster bool) (string, error) {
	v, listener := c.Client.Web, c.Server.Http.Addr
	if cluster {
		v, listener = c.Client.ClusterWeb, c.Cluster.Http.Addr
	}
	if v != "" {
		u, err := url.Parse(v)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", fmt.Errorf("%q is not a URL of an HTTP listener", v)
		}

		return u.Scheme + "://" + u.Host, nil
	}
	target, plain, err := targetOf(apiAddr(c, cluster))
	if err != nil {
		return "", err
	}
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return "", err
	}
	if _, p, err := net.SplitHostPort(listener); err == nil {
		port = p
	} else if n, err := strconv.Atoi(port); err == nil {
		port = strconv.Itoa(n + 2)
	}
	scheme := "https"
	if plain {
		scheme = "http"
	}

	return scheme + "://" + net.JoinHostPort(host, port), nil
}

// webTimeout is how long an HTTP listener, the issuer and roster's account
// app each have to answer.
const webTimeout = 30 * time.Second

// webClient is what a sign-in asks with: the CP's CA and the system's roots,
// since an Ingress in front may well present a public certificate, as the
// issuer does.
func webClient(c *cmd.Config) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if b, err := caBundle(c); err == nil {
		if pool, err := pki.PeerPool(b); err == nil {
			t.TLSClientConfig.RootCAs = pool
		}
	}

	return &http.Client{Timeout: webTimeout, Transport: t}
}

var errNoHost = errors.New("no host in the address")

// targetOf is where an API address is dialed, and whether in plaintext: what
// says http is, and everything else is TLS.
func targetOf(addr string) (target string, plain bool, err error) {
	target = addr
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil {
			return "", false, err
		}
		if u.Host == "" {
			return "", false, fmt.Errorf("%q: %w", addr, errNoHost)
		}
		plain, target = u.Scheme == "http", u.Host
	}
	if _, _, err := net.SplitHostPort(target); err != nil {
		target = net.JoinHostPort(target, "7400")
	}

	return target, plain, nil
}
