// Package sso is what Shale's configuration says of the OIDC issuer people
// sign in through (§33.1): roster with Ory Hydra in front, in the
// deployment it is written for.
//
// The sign-ins themselves are payday's: a page signs in with
// `authoidc.Page` on each HTTP listener, which ends in the same session
// cookie a password mints, and the CLI with `authoidc.Terminal`, which keeps
// an access token for Shale's API and presents it on every call. This
// package turns `auth.oidc` into what those take.
//
// Identity is `sub` and nothing else (`authoidc.Subject`'s rule). roster's
// `sub` is a `Holder.id`, globally unique, which is what Shale's own Holder
// rows are anchored on; the claims beside it are decoration.
package sso

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/lesomnus/xli/cfg/ref"

	"github.com/lesomnus/payday/auth/authoidc"
)

// Config is `auth.oidc` (§36.1).
type Config struct {
	// Issuer is the OIDC issuer, e.g. https://sso.hday.dev. Empty turns
	// single sign-on off.
	Issuer string `yaml:"issuer"`
	// ClientId is the browser's client at the issuer: a confidential one,
	// with the authorization code grant.
	ClientId string `yaml:"client_id"`
	// ClientSecret is its secret: `env:NAME`, `file:PATH`, or the secret
	// itself, as `auth.roster.keys` is. Sent as HTTP Basic, which is what the
	// client must be registered with (`client_secret_basic`).
	ClientSecret string `yaml:"client_secret"`
	// CliClientId is the CLI's client: a public one (no secret), with the
	// authorization code grant on a loopback redirect, the device grant of
	// RFC 8628, and refresh. Empty is no single sign-on from the CLI.
	CliClientId string `yaml:"cli_client_id"`
	// DeviceClientId is CliClientId by the name it had while the CLI signed
	// in with the device grant alone; CliClientId wins when both are set.
	DeviceClientId string `yaml:"device_client_id"`
	// Audience is what the issuer calls Shale's API: the `aud` of the
	// access tokens the CLI presents. `auth.delegation.audience` when
	// empty.
	Audience string `yaml:"audience"`
	// UntypedAccessToken takes an access token typed `JWT` as well as one
	// typed at+jwt, on every path that reads one: the CLI's, and an app's
	// delegation. Ory Hydra, roster's issuer, types every token it signs
	// `JWT`, and no setting of it changes that. What then tells an access
	// token from an ID token is the audience (payday's
	// `authoidc.Config.UntypedAccessToken`), so Shale's API must be no
	// client's id at the issuer; Shale refuses to start where it is one of
	// the clients it knows of.
	UntypedAccessToken bool `yaml:"untyped_access_token"`
	// TenantOrigin and ClusterOrigin are where a browser reaches the two
	// HTTP listeners, e.g. https://shale.hday.dev and
	// https://ops.shale.hday.dev: the callback is `<origin>/oidc/callback`
	// and a logout comes back to `<origin>/`. Required outside development,
	// where the listener's own loopback address is taken.
	TenantOrigin  string `yaml:"tenant_origin"`
	ClusterOrigin string `yaml:"cluster_origin"`
	// Scopes asked for; `openid profile email` by default.
	Scopes []string `yaml:"scopes"`
	// CaFile is the CA the issuer's certificate chains to; empty is the
	// system pool.
	CaFile string `yaml:"ca_file"`
}

// On says whether single sign-on is configured.
func (c Config) On() bool { return c.Issuer != "" }

// Cli is the CLI's client at the issuer, "" for none.
func (c Config) Cli() string {
	if c.CliClientId != "" {
		return c.CliClientId
	}

	return c.DeviceClientId
}

// Path is where each HTTP listener mounts a page's sign-in: `/oidc/login`,
// `/oidc/callback` and `/oidc/logout`.
const Path = "/oidc"

// PathLogin is where a browser begins a sign-in.
const PathLogin = Path + "/login"

// Check refuses a configuration that could not be served: outside
// development, a listener whose origin is not named has no callback the
// issuer could compare.
func (c Config) Check(dev bool) error {
	if !c.On() {
		return nil
	}
	if c.ClientId == "" {
		return errors.New("auth.oidc.client_id: the browser's client at the issuer")
	}
	if c.ClientSecret == "" {
		return errors.New("auth.oidc.client_secret: the browser's client is a confidential one")
	}
	for _, v := range []struct{ name, origin string }{{"tenant_origin", c.TenantOrigin}, {"cluster_origin", c.ClusterOrigin}} {
		if v.origin == "" {
			if !dev {
				return fmt.Errorf("auth.oidc.%s: where a browser reaches the listener, which the issuer compares the callback with exactly", v.name)
			}
			continue
		}
		if _, err := origin(v.origin); err != nil {
			return fmt.Errorf("auth.oidc.%s: %w", v.name, err)
		}
	}

	return nil
}

// HTTPClient is the client the issuer is called with: one that trusts
// `ca_file` when it names a CA, else nil for the system's roots.
func (c Config) HTTPClient() (*http.Client, error) {
	if c.CaFile == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(c.CaFile)
	if err != nil {
		return nil, fmt.Errorf("auth.oidc.ca_file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("auth.oidc.ca_file: %s holds no certificate", c.CaFile)
	}

	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}}, nil
}

// Page is one listener's sign-in at `origin`, landing on `postLogout`, a
// path there, after a sign-out.
func (c Config) Page(origin, postLogout string) (authoidc.PageConfig, error) {
	secret, err := secretRef(c.ClientSecret)
	if err != nil {
		return authoidc.PageConfig{}, fmt.Errorf("auth.oidc.client_secret: %w", err)
	}
	scopes := c.Scopes
	if len(scopes) == 0 {
		scopes = []string{"openid", "profile", "email"}
	}

	return authoidc.PageConfig{
		Issuer:       c.Issuer,
		ClientId:     c.ClientId,
		ClientSecret: secret,
		Origin:       origin,
		Path:         Path,
		PostLogout:   postLogout,
		Scopes:       scopes,
	}, nil
}

// secretRef is `env:NAME`, `file:PATH` or the secret itself, as payday's
// configuration holds one: a file is read again when it is replaced.
func secretRef(v string) (ref.String, error) {
	var s ref.String
	switch {
	case strings.HasPrefix(v, "env:"):
		if os.Getenv(v[4:]) == "" {
			return s, fmt.Errorf("%s is not set", v[4:])
		}

		return s, s.UnmarshalText([]byte("${env:" + v[4:] + "}"))
	case strings.HasPrefix(v, "file:"):
		return s, s.SetFile(v[5:])
	}

	return s, s.UnmarshalText([]byte(strings.TrimSpace(v)))
}

// DevOrigin is a listener's origin in development: its own address, on
// loopback when it is bound to every address.
func DevOrigin(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}

	return "http://" + net.JoinHostPort(host, port)
}

// origin is the scheme and host of a URL, and nothing else.
func origin(v string) (string, error) {
	u, err := url.Parse(v)
	if err != nil {
		return "", err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("%q is not an origin", v)
	}

	return u.Scheme + "://" + u.Host, nil
}

// Origin is a URL's origin, or "" for one that is not http(s).
func Origin(v string) string {
	o, err := origin(v)
	if err != nil {
		return ""
	}

	return o
}
