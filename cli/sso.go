package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"google.golang.org/grpc"

	"github.com/lesomnus/payday/auth/authoidc"
	"github.com/lesomnus/payday/pdcmd"

	"github.com/lesomnus/shale/cmd"
)

// `shale login --sso` (§33.1): the CLI signs a person in through the
// deployment's issuer with payday's `authoidc.Terminal` -- a browser on this
// machine sent back to a listener on loopback, or a code to confirm in a
// browser anywhere -- and keeps the login in its file. Every command after
// presents the login's access token, for Shale's API, to both surfaces, and
// renews it before it ends; `shale logout` removes the file and revokes the
// tokens at the issuer (logout.go).
//
// The issuer, the CLI's client and the API's audience are the control
// plane's to say (`GET /session/ways`), so nothing about the issuer is
// configured here.

// loginFile is where the login is kept: `client.login_file`, or
// `<user config dir>/shale/login.json`.
func loginFile(c *cmd.Config) (string, error) {
	if c.Client.LoginFile != "" {
		return c.Client.LoginFile, nil
	}

	return authoidc.DefaultLoginFile("shale")
}

// terminalOf is the CLI's sign-in through the issuer, as the control plane
// describes it.
func terminalOf(c *cmd.Config) pdcmd.TerminalOf {
	return func(ctx context.Context) (*authoidc.Terminal, error) {
		cluster := c.Client.Addr == "" && c.Client.ClusterAddr != ""
		ways, err := waysOf(ctx, c, apiAddr(c, cluster), cluster)
		if err != nil {
			return nil, err
		}
		if !ways.Sso || ways.Issuer == "" {
			return nil, errors.New("this deployment has no single sign-on: sign in with `shale login @tenant/alias`")
		}
		if ways.CliClientId == "" {
			return nil, errors.New("this deployment's single sign-on has no client for the CLI (auth.oidc.cli_client_id and auth.oidc.audience)")
		}
		file, err := loginFile(c)
		if err != nil {
			return nil, err
		}

		return authoidc.NewTerminal(authoidc.TerminalConfig{Issuer: ways.Issuer, ClientId: ways.CliClientId, Audience: ways.Audience, File: file})
	}
}

// LoginSso signs in through the issuer and keeps the login. A session a
// password sign-in kept for the configured addresses is forgotten, so the
// commands after present the login rather than it.
func LoginSso(ctx context.Context, c *cmd.Config, out io.Writer, o authoidc.LoginOptions) error {
	t, err := terminalOf(c)(ctx)
	if err != nil {
		return err
	}
	o.Out = out
	if err := t.Login(ctx, o); err != nil {
		return err
	}
	for _, cluster := range []bool{false, true} {
		if p, err := sessionFile(apiAddr(c, cluster)); err == nil {
			_ = os.Remove(p)
		}
	}

	return nil
}

// keptLogin is the per-call credentials of a login `shale login --sso`
// kept, or nil when there is none.
func keptLogin(c *cmd.Config) grpc.DialOption {
	file, err := loginFile(c)
	if err != nil {
		return nil
	}
	if _, err := os.Lstat(file); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), webTimeout)
	defer cancel()
	t, err := terminalOf(c)(ctx)
	if err != nil {
		return nil
	}

	return grpc.WithPerRPCCredentials(t.Credentials())
}

func waysOf(ctx context.Context, c *cmd.Config, addr string, cluster bool) (cmd.Ways, error) {
	base, plain, err := webBase(c, addr, cluster)
	if err != nil {
		return cmd.Ways{}, err
	}
	client, err := webClient(c, plain)
	if err != nil {
		return cmd.Ways{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/session/ways", nil)
	if err != nil {
		return cmd.Ways{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return cmd.Ways{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return cmd.Ways{}, fmt.Errorf("%s/session/ways: %s; a control plane from before single sign-on?", base, resp.Status)
	}
	var v cmd.Ways
	if err := json.NewDecoder(io.LimitReader(resp.Body, webLimit)).Decode(&v); err != nil {
		return cmd.Ways{}, err
	}

	return v, nil
}
